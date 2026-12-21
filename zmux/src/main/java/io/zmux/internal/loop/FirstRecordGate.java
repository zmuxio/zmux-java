package io.zmux.internal.loop;

import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.core.Action;
import io.zmux.internal.core.Batch;
import io.zmux.internal.core.CarrierAdmission;
import io.zmux.internal.join.Framing;
import io.zmux.internal.join.Hello;
import io.zmux.internal.util.Bufs;
import io.zmux.internal.wire.VarInt;
import java.nio.ByteBuffer;

/**
 * A carrier whose first record tells what it is: its parameters go out beside the read of that record, which a peer
 * that does not read never holds up. On the carrier's loop.
 */
final class FirstRecordGate implements Inbound {
    private final ListenerHub hub;
    private final SessionBootstrap boot;
    private final Transport carrier;
    private final Runnable shutdown = () -> end(SetupOutcome.silent(ListenerHub.Outcome.REFUSED, new io.zmux.ListenerClosedException()));
    private io.zmux.Cancellation.Registration waitingForOffer;
    private boolean offerDue = true, paused, done;

    FirstRecordGate(ListenerHub hub, SessionBootstrap boot, Transport carrier) {
        this.hub = hub;
        this.boot = boot;
        this.carrier = carrier;
    }

    /** False when the carrier ended. */
    boolean start() {
        boot.setup.phase(carrier.loop(), this::stop);
        carrier.loop().onShutdown(shutdown);
        boot.clock.admitted(boot.clock.now());
        boot.clock.watch(carrier.loop(), bound -> end(SetupOutcome.lapsed(bound)));
        // The listener's close marks itself closed before it stops the setups it knows: one of the two ends this one.
        if (hub.isClosed()) stop();
        if (done) return false;
        carrier.start(this);
        offer();
        return !done;
    }

    private void offer() {
        if (done || !offerDue) return;
        offerDue = false;
        if (!boot.offer(carrier)) classified();
    }

    private void classified() {
        done = true;
        if (waitingForOffer != null) waitingForOffer.close();
        carrier.loop().removeShutdownHook(shutdown);
        if (paused) {
            paused = false;
            if (boot.closing()) carrier.resumeInput();
        }
    }

    private void end(SetupOutcome o) {
        if (done) return;
        boot.finish(o, carrier);
        classified();
    }

    /** The setup was withdrawn, or the carrier was lost under it: its upgrade failed. */
    private void stop() {
        if (hub.isClosed() || boot.setup.withdrawn() || carrier.loop().stopping()) end(SetupOutcome.cancelled());
        else end(SetupOutcome.silent(boot.clock.failure(ListenerHub.Outcome.SETUP_FAILED), new java.io.IOException("the carrier failed before its first record")));
    }


    /** The end of a delivery whose carrier ended: a close under way discards the input. */
    private int ended(SetupOutcome o, int available) {
        end(o);
        return over(available);
    }

    private int over(int available) { return boot.closing() ? available : GONE; }

    @Override
    public int bytes(Transport c, ReadBuf buf, ByteBuffer data, int pos, int lim) {
        if (done) return over(lim - pos);
        if (hub.isClosed() || boot.setup.interrupted()) return ended(SetupOutcome.cancelled(), lim - pos);
        offer();
        if (done) return over(lim - pos);
        int helloAt = ListenerHub.helloOffset(c, data, pos, lim);
        if (helloAt == ListenerHub.HELLO_MORE) return 0;
        if (helloAt >= 0) return join(c, data, pos, lim, helloAt);
        var record = CarrierAdmission.classify(data, pos, lim, ListenerHub.MAX_FIRST_RECORD);
        return switch (record.kind()) {
            case MORE -> 0;
            case SESSION -> {
                if (record.firstRecordLength() == 0) yield 0;
                yield session(c, buf, data, pos, lim);
            }
            case JOIN, LANE -> {
                if (record.firstRecordLength() == 0 || waiting()) yield 0;
                int size = VarInt.lengthOf(data.get(pos));
                byte[] body = new byte[record.firstRecordLength() - size];
                Bufs.get(data, pos + size, body);
                handOff();
                hub.lane(c, body);
                yield GONE;
            }
            default -> ended(SetupOutcome.violation(new java.io.IOException("invalid first record")), lim - pos);
        };
    }

    private int session(Transport c, ReadBuf buf, ByteBuffer data, int pos, int lim) {
        if (c.directions() != Action.DIR_BIDI || boot.existing()) {
            return ended(SetupOutcome.closed(SetupOutcome.Close.REFUSED, ListenerHub.Outcome.REJECTED,
                    new java.io.IOException("the carrier cannot start a session")), lim - pos);
        }
        boot.recognize();
        boot.candidate.identified(c.carrierPeer());
        if (boot.refusalReason() == null && waiting()) {
            // A refusal can queue behind the write without waiting for its receipt.
            if (waitingForOffer == null) waitingForOffer = hub.shutdown.onCancel(() ->
                    c.loop().tryExecute(() -> end(SetupOutcome.refused(hub.shutdownReason()))));
            return 0;
        }
        classified(); // the session keeps the slots until it is published
        var attached = boot.open(c, false);
        return attached == null ? over(lim - pos) : attached.bytes(c, buf, data, pos, lim);
    }

    private int join(Transport c, ByteBuffer data, int pos, int lim, int at) {
        byte[] unit = new byte[lim - at];
        Bufs.get(data, at, unit);
        Hello hello = null;
        try {
            hello = Hello.parseExact(unit, 0, unit.length, at > pos ? Framing.MESSAGE : Framing.STREAM);
        } catch (io.zmux.seal.SecureCarrierException e) {
            if (e.kind() == io.zmux.seal.SecureCarrierException.Kind.INCOMPLETE) return 0;
        }
        if (waiting()) return 0; // the parameters precede the Reply
        handOff(); // the join keeps the slot until it has its result
        if (hello == null) {
            boot.clock.join(boot.clock.pendingJoinDeadline(boot.clock.now()));
            hub.rejectJoin(c, null, "malformed", boot.info.source()); // no parse failure finer than that
        } else hub.join(c, hello, lim - pos, boot);
        return GONE;
    }

    private void handOff() {
        classified();
        boot.finish(SetupOutcome.HANDED_OFF, carrier);
    }

    /** Whether the parameters are still being written: the input then waits for them. */
    private boolean waiting() {
        var driver = boot.driver();
        if (driver == null || !driver.busy()) return false;
        // The record is complete. Only the parameter write is outstanding.
        if (!paused) {
            boot.clock.session(false);
            carrier.pauseInput();
        }
        paused = true;
        return true;
    }

    @Override
    public void written(Transport c, Batch b, int confirmed, Throwable cause) {
        var driver = boot.driver();
        if (driver == null || !driver.owns(b)) {
            b.discard();
            return;
        }
        driver.wrote(b, confirmed, cause);
        if (done) return;
        if (cause != null) end(SetupOutcome.silent(boot.clock.failure(ListenerHub.Outcome.SETUP_FAILED), cause));
        else if (paused && !driver.busy()) {
            paused = false;
            c.resumeInput();
            if (!done && !c.isClosed() && c.inbound() == this) c.redeliver();
        }
    }

    @Override
    public void ended(Transport c, boolean graceful, boolean partial) {
        if (done) return;
        boot.inputEnded();
        var cause = new java.io.EOFException("the carrier ended before its first record");
        end(graceful ? SetupOutcome.closed(SetupOutcome.Close.NO_ERROR, ListenerHub.Outcome.REJECTED, cause)
                : SetupOutcome.silent(ListenerHub.Outcome.REJECTED, cause));
    }
}
