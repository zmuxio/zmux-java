package io.zmux.internal.core;

import java.util.function.Consumer;

/**
 * The settling of a local hold. The hold of an attachment has settled once the peer applied it and every
 * stream record sent on the pipe was acknowledged or reinjected; the peer then sends nothing new on it. The
 * peer applied it when it acknowledged the PIPE_STATUS carrying it (or a later one), when a join held from its
 * Hello was confirmed, or when the attachment has no inbound direction left (no peer outbound to stop).
 * {@link #check} is the one evaluation, run wherever an input changes. Nothing is reinjected for it: data in
 * flight settles through the acknowledgements or the suspect and failure paths.
 */
final class HoldSettle {
    private final PipeTable pipes;
    private final Outbox outbox;
    private final Consumer<Event> emit;
    private final Consumer<Pipe> requestStatus;

    HoldSettle(PipeTable pipes, Outbox outbox, Consumer<Event> emit, Consumer<Pipe> requestStatus) {
        this.pipes = pipes;
        this.outbox = outbox;
        this.emit = emit;
        this.requestStatus = requestStatus;
    }

    /** The settling state of one attachment's local hold. */
    static final class Slot {
        /** Times this end entered the hold. */
        private long gen;
        /** The PIPE_STATUS sequence number carrying the hold; 0: the Hello of a join. */
        private long statusSeq;
        private boolean peerApplied, settled;
        private final WaitList waiters = new WaitList();

        /** Starts a new local hold, carried by the latest PIPE_STATUS (or by the Hello of a join: seq 0). */
        void enter(long seq) {
            gen++;
            statusSeq = seq;
            peerApplied = settled = false;
        }

        long gen() { return gen; }
        boolean settled() { return settled; }
        void register(Waiter w) { waiters.add(w); }
        void cancel(Waiter w) { waiters.remove(w); }
    }

    /** The local hold of p was set or released. */
    void localHoldChanged(Pipe p) {
        Attach a = p.mp();
        if (a == null) return;
        if (p.holdLocal()) a.hold.enter(a.tier.statusSeq());
        else unsettle(p);
        check(p);
    }

    /**
     * An attachment on its way out: its hold settles no more. The one list of held attachments: retired,
     * draining, its outbound half failed or ended (closed), an ABANDON sent, received or queued, or the local
     * confirmation of a Join it joined failed (the attachment ended while still joining: the peer's was discarded).
     */
    private static boolean ending(Attach a) {
        int out = a.health.out();
        return a.health.retired() || a.health.draining() || out == Attach.OUT_FAILED || out == Attach.OUT_CLOSED
                || a.health.abandonSent() || a.health.abandonRecv() || a.health.abandonQueued()
                || (a.handshaking() && a.health.in() == Attach.IN_ENDED);
    }

    /** Settles the local hold of p once its conditions hold. */
    void check(Pipe p) {
        Attach a = p.mp();
        if (a == null || !p.holdLocal() || a.hold.settled || ending(a)) return;
        if (p.in() == null || a.health.in() == Attach.IN_ENDED) a.hold.peerApplied = true;
        if (!a.hold.peerApplied || PathHealth.unackedStream(p)) return;
        a.hold.settled = true;
        emit.accept(Event.pipeHoldSettled(p));
        a.hold.waiters.wakeAll(outbox);
    }

    /** The acknowledgement of p's PIPE_STATUS seq: the peer applied the hold that status or an earlier one carried. */
    void statusAcked(Pipe p, long seq) {
        Attach a = p.mp();
        if (a == null || !p.holdLocal() || seq < a.hold.statusSeq) return;
        a.hold.peerApplied = true;
        check(p);
    }

    /** The confirmation of a local join: a hold its Hello carried is applied by the peer. */
    void joined(Pipe p) {
        Attach a = p.mp();
        if (p.holdLocal() && a.hold.statusSeq == 0) a.hold.peerApplied = true;
        check(p);
    }

    /** Clears the settling of an attachment going away and wakes its waiters. */
    void ended(Pipe p) {
        if (p.mp() != null) unsettle(p);
    }

    private void unsettle(Pipe p) {
        Attach a = p.mp();
        a.hold.peerApplied = a.hold.settled = false;
        a.hold.waiters.wakeAll(outbox);
    }

    /**
     * Evaluates every local hold again after a suspension ended, conclusions from before it not carried over:
     * the peer applies the hold anew through a new PIPE_STATUS.
     */
    void resumed() {
        for (Pipe p : pipes.all()) {
            Attach a = p.mp();
            if (a == null || !p.holdLocal() || ending(a)) continue;
            a.hold.peerApplied = a.hold.settled = false;
            if (p.in() != null && a.health.in() != Attach.IN_ENDED) {
                requestStatus.accept(p);
                a.hold.statusSeq = a.tier.statusSeq();
            }
            check(p);
        }
    }

    /**
     * One attempt of a wait for the local hold of pipe id to settle: true once it has, false after registering
     * sig. gen[0] is the generation of the hold the caller waits for, 0 on its first attempt; it is set to the
     * current one.
     *
     * @throws CoreException INVALID when the attachment failed, is going away or unknown; PIPE_NOT_HELD
     *     when the hold is not in force, or of another generation than the one waited for
     */
    boolean attempt(long id, long[] gen, Waiter sig) throws CoreException {
        Pipe p = pipes.get(id);
        if (p == null || (p.mp() != null && ending(p.mp()))) throw CoreException.of(CoreException.Reason.INVALID);
        Attach a = p.mp();
        if (a == null || !p.holdLocal() || (gen[0] != 0 && gen[0] != a.hold.gen)) throw CoreException.pipeNotHeld(id);
        gen[0] = a.hold.gen;
        if (a.hold.settled) return true;
        a.hold.register(sig);
        return false;
    }

    void cancel(long id, Waiter sig) {
        Pipe p = pipes.get(id);
        if (p != null && p.mp() != null) p.mp().hold.cancel(sig);
    }
}
