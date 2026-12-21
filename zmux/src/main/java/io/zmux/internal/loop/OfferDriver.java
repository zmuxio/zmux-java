package io.zmux.internal.loop;

import io.zmux.ClockDomain;
import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.core.Batch;
import io.zmux.internal.core.OfferReceipt;
import io.zmux.internal.core.OfferWriter;
import io.zmux.internal.core.Time;
import io.zmux.internal.loop.SessionHost.DomainTimer;
import java.io.InterruptedIOException;
import java.nio.ByteBuffer;

/**
 * Writes an {@link OfferWriter}'s records on a carrier that no session owns, and is the one writer of a close there: it
 * then takes the carrier's input over and closes in two periods, each set once: the writes end within the close's limit,
 * and from their end the peer has a whole linger to read them. On the carrier's loop.
 */
final class OfferDriver implements Inbound {
    private final OfferWriter writer;
    private final Transport carrier;
    private final SessionHost loop;
    private final ClockDomain clock;
    private final Batch out = new Batch();
    private final DomainTimer retry = new DomainTimer() {
        @Override public void fire(long now) { pump(); }
    };
    /** Bounds the writes of the close, then the linger after them. */
    private final DomainTimer bound = new DomainTimer() {
        @Override public void fire(long now) { end(); }
    };
    private final Runnable shutdown = this::end;
    private boolean writing, closing, lingering, inputEnded, done;

    OfferDriver(OfferWriter writer, Transport carrier, ClockDomain clock) {
        this.writer = writer;
        this.carrier = carrier;
        this.clock = clock;
        loop = carrier.loop();
        out.workspace(((PhysicalTransport) carrier).encoder());
    }

    /** Writes what is due; what shaping holds back goes when its time comes. */
    void pump() {
        if (writing || done) return;
        retry.cancelTimer();
        if (carrier.isClosed()) {
            if (closing) end();
            return;
        }
        if (writer.poll(out, clock.now())) {
            writing = true;
            carrier.write(out);
        } else if (closing && writer.closed()) {
            linger();
        } else {
            long at = writer.nextTimeout();
            if (at != Time.NEVER) retry.arm(loop, clock, at);
        }
    }

    /** Whether b is this driver's batch. */
    boolean owns(Batch b) { return b == out; }

    /** The write of b, this driver's, ended. */
    void wrote(Batch b, int confirmed, Throwable cause) {
        writing = false;
        writer.written(b, confirmed, cause, clock.now());
        if (done) {
            writer.discard();
            return;
        }
        if (cause == null) pump();
        else if (closing) end();
    }

    /** Parameters are at the carrier or on their way: they bind the session. */
    boolean submitted() { return writer.submitted(); }

    /** Parameters are on their way: another writer waits for them. */
    boolean busy() { return writer.submitted() && !writer.idle(); }

    /** Nothing follows what is in flight. */
    void abandon() {
        if (done) return;
        done = true;
        retry.cancelTimer();
        if (!writing) writer.discard();
    }

    /** What the carrier bears; nothing when no parameters went out. */
    OfferReceipt receipt() { return writer.submitted() ? writer.receipt() : OfferReceipt.NONE; }

    /**
     * Ends the carrier with reason behind the parameters, written within limit, and lingers after that; ended: the peer
     * sent its last byte. Only the first call acts.
     */
    void close(SetupOutcome.Close reason, long limit, boolean ended) {
        if (closing) return;
        closing = true;
        inputEnded = ended;
        CarrierSetup setup = carrier.setup();
        setup.phase(loop, () -> {});
        loop.onShutdown(shutdown);
        bound.arm(loop, clock, Time.add(clock.now(), limit));
        boolean started = carrier.inbound() != null;
        writer.close(reason.application(), reason.code(), reason.reason());
        if (started) carrier.rebind(this);
        else carrier.start(this);
        pump();
    }

    /** The close is written: its linger runs from now. */
    private void linger() {
        if (lingering) return;
        lingering = true;
        bound.arm(loop, clock, Time.add(clock.now(), writer.lingerTimeout()));
        carrier.shutdownOutput();
        if (inputEnded) end();
    }

    private void end() {
        if (done) return;
        done = true;
        retry.cancelTimer();
        bound.cancelTimer();
        loop.removeShutdownHook(shutdown);
        carrier.setup().close(writing ? new InterruptedIOException("carrier closed with its last records unwritten") : null);
        writer.discard();
    }

    @Override public int bytes(Transport t, ReadBuf buf, ByteBuffer data, int pos, int lim) { return lim - pos; }

    @Override public void ended(Transport t, boolean graceful, boolean partial) {
        inputEnded = true;
        if (lingering || !graceful) end();
    }

    @Override public void written(Transport t, Batch b, int confirmed, Throwable cause) {
        if (owns(b)) wrote(b, confirmed, cause);
        else b.discard();
    }
}
