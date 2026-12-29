package io.zmux.internal.core;

import io.zmux.internal.util.Seq;
import io.zmux.internal.wire.FrameKind;
import io.zmux.internal.wire.TransportError;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.OptionalLong;

/**
 * Failure detection of the attachments: PTO, SUSPECT, failure and dead timeouts, PIPE_PING pacing, drains,
 * PIPE_ABANDON exchange, retirement, fate groups and the last-pipe rule.
 */
final class PathHealth {
    /** What PathHealth asks of the rest of the path layer and the session. */
    interface Port {
        /** See {@link Retention}. */
        void checkLeaving();

        /** See {@link Joins}. */
        void backoffCleared();

        /** See {@link HoldSettle}: p's attachment is going away. */
        void holdEnded(Pipe p);

        /** See {@link Joins}. */
        void joinFailed();

        /** See {@link Probation}. */
        boolean busyBackup(Pipe p, long now);

        /** Re-checks whether a closing session finished lingering. */
        void checkLingerDone();

        /** See {@link Tiers}. */
        void checkTakeover();

        /** Closes the session. */
        void closeWith(SessionError e, Lifecycle.CloseFrame fr);

        /** Queues an event (with the session's quality floor check). */
        void emit(Event e);

        /** See {@link PathSession}. */
        void emitPipeState(Pipe p);
        void emitRetired(Pipe p);

        /** Whether the session is closing. */
        boolean isClosing();

        /** The effective idle timeout as known now, 0 when none. */
        long idleTimeout();

        /** The inbound linger after a graceful close. */
        long lingerTimeout();

        /** The session clock. */
        long now();

        /** See {@link PathSession}. */
        boolean peerAttached(Pipe p);

        /** See {@link Joins}. */
        void peerIdRetired(long id);

        /** See {@link Probation}. */
        void probationFailed(Pipe p);

        /** See {@link Probation}. */
        void probationSuspect(Pipe p);

        /** See {@link Joins}. */
        void refusedForResources();

        /** See {@link Retention}. */
        void reinjectPipe(Pipe p);

        /** The session state. */
        SessionState state();

        /** See {@link PathSession}. */
        void suspectedRedundantAck(Pipe p);

        /** See {@link Resume}. */
        void suspend(Throwable cause);

        /** See {@link Retention}. */
        void unsettle(Pipe p);

        /**
         * Whether records or stream data wait for lane ol of p: wantsWrite with p's carrier taken to accept bytes.
         * Data held back by the peer's credit, the limiter or a shaping delay does not wait for the carrier, nor does
         * data the scheduler would place on another pipe.
         */
        boolean waitsFor(Pipe p, Pipe.OutLane ol);
    }

    static final long NO_STALL = Long.MIN_VALUE;

    private final Port port;
    private final CoreConfig cfg;
    private final SessionStats stats;
    private final Features feat;
    private final PipeTable pipes;
    private final AckEngine ack;
    private final KeepAlive ka;
    private final Outbox outbox;
    private final PathMetrics metrics;
    private final TimerHeap silence = new TimerHeap();
    private final TimerHeap outboundRtt = new TimerHeap();
    private final ArrayList<Pipe> activeStallOrder = new ArrayList<>();
    private final ArrayList<Pipe> references = new ArrayList<>();
    private final Comparator<Pipe> referenceOrder = Comparator.comparingLong(this::provenCost)
            .thenComparingLong(p -> p.id);
    private final LinkedHashSet<SilenceDeadline> silenceMembers = new LinkedHashSet<>();
    private int liveInbound;
    private long silenceRttDelay = 2 * Time.SECOND;
    private static final long SILENCE_BASE = 15 * Time.SECOND;
    private final long[] pingTimes = new long[8];
    private int pingIdx;
    private int pingCount;

    PathHealth(CoreConfig cfg, SessionStats stats, Features feat, PipeTable pipes, AckEngine ack, KeepAlive ka, Outbox outbox, PathMetrics metrics,
               Port port) {
        this.port = port;
        this.cfg = cfg;
        this.stats = stats;
        this.feat = feat;
        this.pipes = pipes;
        this.ack = ack;
        this.ka = ka;
        this.outbox = outbox;
        this.metrics = metrics;
    }

    private int pingSlots(long now) {
        int slots = pingTimes.length - pingCount;
        while (slots < pingTimes.length && now >= pingExpiry(slots)) slots++;
        return slots;
    }

    private long pingExpiry(int slots) {
        return Time.add(pingTimes[(pingIdx + slots) % pingTimes.length], Time.SECOND);
    }

    private static boolean pingWaiter(Pipe p) {
        return p.liveOut() && p.mp().health.needPing && !p.out().failed() && !p.mp().handshaking()
                && FrameClass.maySend(p, FrameKind.PIPE_PING, p.id);
    }

    static boolean pingCanCompete(Pipe p, long now) {
        if (!pingWaiter(p) || !p.holdState().mayWrite(HoldState.Kind.OTHER)) return false;
        var lane = p.out().lane(0);
        return lane != null && !lane.st.shut() && !lane.tx.writing() && !lane.tx.notWritable()
                && !lane.tx.hasParked() && !Shaping.delaying(p, now);
    }

    boolean pingAllowed(Pipe p, long now) {
        if (!pingWaiter(p)) return false;
        int slots = pingSlots(now);
        if (slots == 0) return false;
        if (slots >= pipes.all().size()) return true;
        long since = p.mp().health.pingSince;
        for (Pipe q : pipes.all()) {
            if (q == p || !pingCanCompete(q, now)) continue;
            long other = q.mp().health.pingSince;
            if ((other < since || (other == since && q.id < p.id)) && --slots == 0) return false;
        }
        return true;
    }

    /** Whether a's kept settings still apply: it has not left the suspicion they were kept for. */
    private static boolean kept(Attach a) {
        if (a.health.out == Attach.OUT_SUSPECT) return true;
        a.unkept();
        return false;
    }

    /** The suspicion floor of a: its own, else the session's. */
    private long floorOf(Attach a) { return a.suspectFloor() > 0 ? a.suspectFloor() : cfg.suspectFloor(); }

    /**
     * The dead timeout of a (0: derived, negative: stall-based failure off): its own when set; else off on a carrier
     * that reports its own failure; else the session's.
     */
    private long deadOf(Attach a) {
        if (a.deadTimeout() != 0) return a.deadTimeout();
        return a.ownFailure() ? -1 : cfg.deadTimeout();
    }

    /** The dead timeout in force for a: the one it turned suspect under while it is suspect and the settings changed. */
    private long deadInForce(Attach a) { return kept(a) && a.keptHeld() ? a.keptDead() : deadOf(a); }

    /**
     * Whether a stall never fails p: its dead timeout in force is off. It still turns suspect, is avoided, reinjected
     * and probed, and fails on its carrier's error or end, the drain deadline, removal and inbound silence.
     */
    boolean stallDeathOff(Pipe p) { return deadInForce(p.mp()) < 0; }

    /** Before the settings change: a suspect pipe keeps the values it turned suspect under. */
    void keepSuspect(Pipe p) {
        Attach a = p.mp();
        if (a == null || !kept(a) || a.keptHeld()) return;
        a.kept(floorOf(a), deadOf(a));
    }

    long tSuspect(Pipe p) {
        Attach a = p.mp();
        long f = kept(a) && a.keptHeld() ? a.keptFloor() : floorOf(a);
        return Math.max(f, Time.mul(metrics.stallCost(p), 2));
    }

    long tFail(Pipe p) {
        return Math.max(tSuspect(p), Math.max(2 * Time.SECOND, Time.mul(metrics.stallCost(p), 8)));
    }

    private long provenCost(Pipe p) { return metrics.provenCost(p); }

    /** Records delivery after applying the ACK to both the estimator and the stall clock. */
    void ackDelivered(Pipe p, long elicitingEnd, long rttSampleEnd, long now) {
        var slot = p.mp().projection;
        if (!slot.currentSend(elicitingEnd) || !slot.currentSend(rttSampleEnd)) return;
        p.mp().health.deliveryGeneration = slot.sendGeneration();
        p.mp().health.deliveredAt = now;
        p.mp().health.deliveredCost = provenCost(p);
    }

    private long deliveryExpiry(Pipe p, boolean liveIn) {
        Attach a = p.mp();
        Slot h = a.health;
        var snapshot = a.projection.snapshot();
        if (!liveIn || !metrics.pipeUsable(p, false) || snapshot == null || !snapshot.peerAttached()
                || !snapshot.send().settled() || h.deliveryGeneration != a.projection.sendGeneration()
                || !a.rtt().has()) return NO_STALL;
        long cost = provenCost(p);
        long expiry = Time.add(h.deliveredAt, Time.mul(Math.min(h.deliveredCost, cost), 2));
        if (a.link.unacked()) expiry = Math.min(expiry, Time.add(a.tref(), cost));
        return Math.min(expiry, writeDue(p));
    }

    boolean liveReturn() {
        for (Pipe p : pipes.all()) {
            Attach a = p.mp();
            if (a != null && p.in() != null && !a.health.retired && a.health.in == Attach.IN_OPEN
                    && (a.topologyExcluded() & Action.DIR_IN) == 0) return true;
        }
        return false;
    }

    boolean deliveringAfter(Pipe p, long anchor, long now, boolean liveIn) {
        return p.mp().health.deliveredAt > anchor && now < deliveryExpiry(p, liveIn);
    }

    private static boolean runsOutboundStall(Pipe p) {
        Attach a = p.mp();
        return a != null && p.out() != null && !p.out().failed() && !a.handshaking()
                && !a.health.retired && (a.topologyExcluded() & Action.DIR_OUT) == 0;
    }

    private void activeStalls(long now, boolean apply, boolean liveIn) {
        activeStallOrder.clear();
        references.clear();
        boolean stalled = false;
        for (Pipe p : pipes.all()) {
            if (!runsOutboundStall(p) || p.mp().health.out != Attach.OUT_ACTIVE) continue;
            activeStallOrder.add(p);
            stalled |= (liveIn && p.mp().link.unacked()) || writeStall(p) != NO_STALL;
        }
        if (!stalled) {
            activeStallOrder.clear();
            return;
        }
        // Withdrawal only propagates from smaller to larger cost.
        activeStallOrder.sort(referenceOrder);
        for (Pipe p : activeStallOrder) {
            Attach a = p.mp();
            if (a.health.out != Attach.OUT_ACTIVE) continue;
            long base = tSuspect(p);
            long writeDue = writeDue(p);
            long ackDue = Time.NEVER;
            if (liveIn && a.link.unacked()) {
                long anchor = a.tref();
                ackDue = Time.add(anchor, base);
                // However fast the reference is, p's bytes take their time.
                long least = Math.max(floorOf(a), Time.mul(PathMetrics.provenTransmit(p), 2));
                for (Pipe q : references) {
                    long relative = Math.max(least, Time.mul(provenCost(q), 3));
                    if (relative >= base) break;
                    if (q.mp().health.deliveredAt <= anchor) continue;
                    long expiry = deliveryExpiry(q, true);
                    if (now >= expiry) continue;
                    ackDue = Time.add(anchor, relative);
                    at(expiry);
                    break;
                }
            }
            long due = Math.min(ackDue, writeDue);
            if (at(due)) {
                if (apply) {
                    a.projection.fault(ackDue <= writeDue
                            ? io.zmux.DirectionHealth.Reason.ACK_STALL : io.zmux.DirectionHealth.Reason.WRITE_STALL);
                    makeSuspect(p);
                }
            } else if (now < deliveryExpiry(p, liveIn)) {
                references.add(p);
            }
        }
        references.clear();
        activeStallOrder.clear();
    }

    /** The protocol's probe interval for an attachment without an outbound direction at the peer. */
    static final long UNPAIRED_PROBE = 15 * Time.SECOND;

    /** The probe interval k of the pipe: its own (-1: none), else the session's; at most 15 s, and never 0, without a peer outbound direction. */
    long probeInterval(Pipe p) {
        long session = cfg.probeInterval();
        return probeInterval(p.mp().probeInterval(), session == CoreConfig.PROBE_AUTO ? autoProbe(port.idleTimeout()) : session, p.in() == null);
    }

    /**
     * The interval of {@link CoreConfig#PROBE_AUTO}: the probes of an idle session are as far apart as its keep-alive may
     * be, so that two ends which agreed on a long idle timeout are left alone that long.
     */
    static long autoProbe(long idleTimeout) {
        return idleTimeout > 0 ? Math.max(idleTimeout / 2, Time.SECOND) : UNPAIRED_PROBE;
    }

    /**
     * How often SESSION_EPOCH repeats on the pipe: its probe interval, or 15 s where its probes are off or follow a longer
     * idle timeout, since an epoch change is not idle.
     */
    long epochRepeat(Pipe p) {
        long k = probeInterval(p);
        boolean auto = p.mp().probeInterval() < 0 && cfg.probeInterval() == CoreConfig.PROBE_AUTO;
        return k == 0 || (auto && k > UNPAIRED_PROBE) ? UNPAIRED_PROBE : k;
    }

    static long probeInterval(long own, long session, boolean unpaired) {
        long k = own >= 0 ? own : session;
        return unpaired ? (k == 0 ? UNPAIRED_PROBE : Math.min(k, UNPAIRED_PROBE)) : k;
    }

    /**
     * The pipe's current probe wait, drawn once per wait: in [k_eff(1 - j), k_eff] with k_eff =
     * min(k, max(1 s, k - H_p)), so that the probe reaches the carrier within k of the previous ack-eliciting byte however
     * long shaping holds it; the first wait of the bootstrap pipe in [0, k_eff] when j > 0 (a joined pipe carried
     * the joiner's PIPE_PING, so both of its ends draw as usual). 0 when the idle probes are off.
     */
    long probeWait(Pipe p) {
        Attach a = p.mp();
        long k = probeInterval(p);
        if (k == 0) return 0;
        Slot h = a.health;
        if (h.probeHold < 0) { // the wait starts: H_p as bounded now
            Shaping sh = pipes.shaping();
            h.probeHold = sh == null ? 0 : sh.maxHold(p);
        }
        long kEff = effectiveInterval(k, h.probeHold);
        double j = Double.isNaN(a.probeJitter()) ? cfg.probeJitter() : a.probeJitter();
        if (j <= 0) return kEff;
        if (Double.isNaN(h.probeDraw)) h.probeDraw = cfg.random().nextDouble();
        return probeWait(kEff, drawJitter(p.id, h.pingsSent, j), h.probeDraw);
    }

    /** The jitter a wait is drawn with: 1 (the whole interval) for the bootstrap pipe's first wait only. */
    static double drawJitter(long pipeId, long pingsSent, double j) {
        return pipeId == 0 && pingsSent == 0 ? 1 : j;
    }

    /** k_eff = min(k, max(1 s, k - H_p)): a k below 1 s is never raised. */
    static long effectiveInterval(long k, long hold) {
        if (k <= Time.SECOND) return k;
        return Math.max(Time.SECOND, k - Math.max(hold, 0));
    }

    /** The wait k(1 - j u) for a uniform draw u in [0, 1); j = 1 draws from the whole interval. */
    static long probeWait(long k, double j, double u) {
        return Math.max(1, (long) (k * (1 - j * u)));
    }

    /** Normal idle probes and the mandatory held cadence share the same pending PIPE_PING. */
    private long nextProbe(Pipe p, long now) {
        Attach a = p.mp();
        long due = Time.NEVER;
        if (!a.link.unacked()) {
            long interval = probeWait(p);
            long standby = cfg.standbyProbe();
            if (standby > 0 && port.busyBackup(p, now) && (interval == 0 || standby < interval)) interval = standby;
            if (interval > 0) due = Time.add(Math.max(a.link.lastElicit(), a.link.liveAt()), interval);
        }
        if (p.held()) {
            long cadence = cfg.standbyProbe() > 0 ? cfg.standbyProbe() : CoreConfig.DEFAULT_STANDBY_PROBE;
            long last = a.health.pingsSent == 0 ? a.joining.attachedAt() : a.health.lastPing;
            due = Math.min(due, Time.add(last, cadence));
        }
        return due;
    }

    long tDead(Pipe p) {
        Attach a = p.mp();
        return deadLimit(deadInForce(a), tSuspect(p), tFail(p));
    }

    private long deadLimit(long configured, long suspect, long fail) {
        if (configured < 0) return Time.NEVER;
        if (configured > 0) return Math.max(suspect, configured);
        if (feat.resume()) return fail;
        long idle = ka.idleTimeout();
        return Math.max(fail, (idle == 0 ? 30 * Time.SECOND : idle) / 2);
    }

    private long lastInboundLimit(Attach a) {
        long pto = 0;
        for (Pipe p : pipes.all()) if (p.liveOut()) pto = Math.max(pto, metrics.pto(p));
        if (pto == 0) pto = metrics.initialPto();
        long suspect = Math.max(floorOf(a), Time.mul(pto, 2));
        long fail = Math.max(suspect, Math.max(2 * Time.SECOND, Time.mul(pto, 8)));
        return deadLimit(deadOf(a), suspect, fail);
    }

    /**
     * The start of the oldest write stall on p, or NO_STALL: a lane whose carrier takes no bytes while records or
     * stream data wait for it (waitsFor). A lane refused only because nothing could be written, for lack of data or
     * of the peer's credit or under the limiter, has no stall. The lanes share one connection: while one of them
     * takes bytes, what blocks another is the peer's flow control, so the stall starts no earlier than that.
     */
    long writeStall(Pipe p) {
        if (p.out() == null) return NO_STALL;
        Pipe.OutLane oldest = stalledLane(p);
        if (oldest == null) return NO_STALL;
        long t = Math.max(oldest.tx.stallAt(), p.out().tookAt());
        return p.mp() == null ? t : Math.max(t, p.mp().link.liveAt());
    }

    /** When a write stall makes p suspect, NEVER without one: the bytes of the write in progress may take their time. */
    long writeDue(Pipe p) {
        long start = writeStall(p);
        if (start == NO_STALL) return Time.NEVER;
        long mayTake = metrics.transmit(p, stalledLane(p).tx.inCall());
        return Time.add(start, Math.max(tSuspect(p), Time.mul(Time.add(metrics.pto(p), mayTake), 2)));
    }

    private Pipe.OutLane stalledLane(Pipe p) {
        Pipe.OutLane oldest = null;
        for (Pipe.OutLane ol : p.out().lanes) {
            if (!(ol.tx.writing() || ol.tx.notWritable()) || ol.st.shut()) continue;
            if (!ol.tx.writing() && !port.waitsFor(p, ol)) continue;
            if (oldest == null || ol.tx.stallAt() < oldest.tx.stallAt()) oldest = ol;
        }
        return oldest;
    }

    boolean otherActive(Pipe p) {
        for (Pipe q : pipes.all()) {
            if (q != p && q.servingOut() && !q.out().failed()
                    && q.mp().health.out == Attach.OUT_ACTIVE && (q.mp().topologyExcluded() & Action.DIR_OUT) == 0
                    && port.peerAttached(q)) return true;
        }
        return false;
    }

    private long nextT;

    /** Counts pipe state changes, so that a timer pass can tell whether it made other deadlines due. */
    private long stateGen;

    long stateGen() { return stateGen; }

    void stateChanged() { stateGen++; }

    private long timerNow;
    private boolean timerApply;

    /**
     * Whether deadline t is due. Every deadline here changes a pipe's state when processed: one
     * that passed but was not processed yet stays pending without apply, so that a driver asking
     * for the next deadline between its passing and the timer pass still arms a timer for it.
     */
    private boolean at(long t) {
        if (t == Time.NEVER) return false;
        if (timerNow >= t) {
            if (!timerApply) nextT = Math.min(nextT, t);
            return true;
        }
        nextT = Math.min(nextT, t);
        return false;
    }

    /** Evaluates the per-pipe deadlines; with apply it acts on the due ones. Returns the earliest pending one. */
    long pipeTimers(long now, boolean apply) {
        nextT = Time.NEVER;
        timerNow = now;
        timerApply = apply;
        boolean liveIn = liveReturn();
        for (int i = 0; i < pipes.all().size(); i++) {
            Pipe p = pipes.all().get(i);
            Attach a = p.mp();
            if (a == null || a.health.retired) continue;
            if (a.handshaking()) {
                // No stall clock runs until the attachment is ACTIVE. The join deadline runs
                // from JOINING, a join the cap or the backoff holds included.
                if (a.joining() && a.verified() == null && at(Time.add(a.joining.attachedAt(), cfg.joinDeadline())) && apply) {
                    failPipe(p, TransportError.PIPE_FAILED, new io.zmux.JoinTimeoutException());
                }
                continue;
            }
            if (a.health.out == Attach.OUT_DRAINING) {
                if (runsOutboundStall(p) && !a.health.drainSuspect) {
                    long ackDue = liveIn && a.link.unacked() ? Time.add(a.tref(), tSuspect(p)) : Time.NEVER;
                    if (at(Math.min(ackDue, writeDue(p))) && apply) {
                        a.health.drainSuspect = true;
                        port.reinjectPipe(p);
                    }
                }
                if (at(Time.add(a.health.drainStart, tFail(p))) && apply) {
                    failPipe(p, TransportError.PIPE_FAILED, null);
                    continue;
                }
            }
            if (p.out() != null && !a.health.needPing && (a.health.out == Attach.OUT_ACTIVE || a.health.out == Attach.OUT_SUSPECT
                    || (p.held() && a.health.out == Attach.OUT_DRAINING && FrameClass.maySend(p, FrameKind.PIPE_PING, p.id)))
                    && at(nextProbe(p, now)) && apply) {
                requestPing(p, now);
                pipes.wakeWriters();
            }
            if (a.health.abandonAcked && !a.health.abandonRecv && !a.health.unilateral) {
                if (at(Time.add(a.health.ackedAbandonAt, Math.max(2 * Time.SECOND, Time.mul(maxPto(), 3)))) && apply) {
                    a.health.unilateral = true;
                    outbox.action(new Action(Action.Kind.ABORT, p.id, 0, Action.DIR_BIDI));
                    if (p.out() != null && a.health.out != Attach.OUT_FAILED) {
                        a.health.out = Attach.OUT_CLOSED;
                        p.endFirstRtt(null);
                    }
                    if (p.in() != null) a.health.in = Attach.IN_ENDED;
                    refreshSilence(p);
                    maybeRetire(p);
                    continue;
                }
            }
            if (a.health.lingering && a.health.in == Attach.IN_OPEN && at(a.health.lingerUntil) && apply) {
                a.health.in = Attach.IN_ENDED;
                outbox.action(new Action(Action.Kind.CLOSE, p.id, 0, Action.DIR_IN));
                refreshSilence(p);
                maybeRetire(p);
            }
        }
        if (apply) silence.fireDue(now);
        liveIn = liveReturn();
        activeStalls(now, apply, liveIn);
        for (int i = 0; i < pipes.all().size(); i++) {
            Pipe p = pipes.all().get(i);
            Attach a = p.mp();
            if (!runsOutboundStall(p) || a.health.out != Attach.OUT_SUSPECT || stallDeathOff(p)) continue;
            if (at(suspectFailure(p, liveIn)) && apply) failPipe(p, TransportError.PIPE_FAILED, null);
        }
        return Math.min(nextT, silence.earliest());
    }

    /**
     * When the stall of suspect pipe p fails it, by the stall that started first, the ack stall on a tie. The peer's
     * acknowledgements can wait behind the data it sends, so data that arrives defers the failure of an ack stall; with
     * another active pipe not beyond the limit of the last one.
     */
    long suspectFailure(Pipe p, boolean liveIn) {
        Attach a = p.mp();
        boolean other = otherActive(p);
        long limit = other ? tFail(p) : tDead(p);
        long ws = writeStall(p);
        if (liveIn && a.link.unacked() && (ws == NO_STALL || a.tref() <= ws)) {
            long due = Time.add(Math.max(a.tref(), a.link.dataAt()), limit);
            return other ? Math.min(due, Time.add(a.tref(), Math.max(tDead(p), limit))) : due;
        }
        return ws == NO_STALL ? Time.NEVER : Time.add(ws, limit);
    }

    /**
     * Refreshes the shared inputs changed by a path transition or an RTT sample. Inbound traffic
     * can only postpone the check. A decrease in the shared delay can advance an existing check.
     */
    void refreshSilence(Pipe p) {
        Attach a = p.mp();
        Slot slot = a.health;
        int previousInbound = liveInbound;
        boolean in = p.liveIn();
        if (in != slot.countedInbound) {
            liveInbound += in ? 1 : -1;
            slot.countedInbound = in;
        }
        if (p.liveOut()) {
            if (slot.rttKey == null) slot.rttKey = new TimerHeap.Entry();
            long key = -a.rtt().smoothed();
            if (slot.rttKey.deadline() != key) outboundRtt.schedule(slot.rttKey, key);
        } else if (slot.rttKey != null) {
            outboundRtt.remove(slot.rttKey);
        }
        long nextRttDelay = Math.max(2 * Time.SECOND, Time.mul(srttMax().orElse(0), 2));
        SilenceDeadline check = slot.silence;
        boolean eligible = in && p.out() == null && slot.in == Attach.IN_OPEN && !a.handshaking();
        if (!eligible && check != null) {
            silence.remove(check);
            silenceMembers.remove(check);
            slot.silence = null;
            check = null;
        }
        boolean earlier = liveInbound < previousInbound || nextRttDelay < silenceRttDelay;
        silenceRttDelay = nextRttDelay;
        // A change to or from the last inbound path also changes which
        // timeout applies, even if the maximum smoothed RTT is unchanged.
        if (liveInbound == 1 || previousInbound == 1) {
            refreshLastSilence();
        } else if (earlier) {
            for (SilenceDeadline timer : silenceMembers) {
                long deadline = timer.actualDeadline();
                if (deadline < timer.deadline()) silence.schedule(timer, deadline);
            }
        }
        if (eligible && check == null) {
            check = new SilenceDeadline(p);
            slot.silence = check;
            silenceMembers.add(check);
            silence.schedule(check, check.actualDeadline());
        }
    }

    void refreshLastSilence() {
        for (SilenceDeadline timer : silenceMembers) silence.schedule(timer, timer.actualDeadline());
    }

    void closeTimers() {
        silence.clear();
        silenceMembers.clear();
        outboundRtt.clear();
    }

    long inboundSilenceDeadline() { return silence.earliest(); }

    private final class SilenceDeadline extends TimerHeap.Timer {
        private final Pipe pipe;

        SilenceDeadline(Pipe pipe) { this.pipe = pipe; }

        long actualDeadline() {
            PathSession.Link link = pipe.mp().link;
            long slack = Math.max(silenceRttDelay, link.maxGap() - SILENCE_BASE);
            long limit = Time.add(SILENCE_BASE + liveInbound * Time.SECOND / 8, slack);
            if (liveInbound == 1) limit = Math.max(limit, lastInboundLimit(pipe.mp()));
            return Time.add(link.lastRecord(), limit);
        }

        @Override
        public void fire(long now) {
            long deadline = actualDeadline();
            if (deadline > now) {
                silence.schedule(this, deadline);
                return;
            }
            pipe.mp().projection.fault(io.zmux.DirectionHealth.Reason.INBOUND_SILENCE);
            failPipe(pipe, TransportError.PIPE_FAILED, null);
        }
    }

    /** The PIPE_PING rate limit deadline while a pipe waits to ping; Time.NEVER when none. */
    long pingTimer(long now, boolean apply) {
        int slots = pingTimes.length - pingCount;
        if (pingCount == 0 || slots >= pipes.all().size()) return Time.NEVER;
        int waiters = 0;
        for (Pipe p : pipes.all()) {
            if (pingCanCompete(p, now) && ++waiters > slots) {
                long due = pingExpiry(slots);
                if (!apply || due > now) return due;
                pingCount = pingTimes.length - pingSlots(now);
                pipes.wakeWriters();
                break;
            }
        }
        return Time.NEVER;
    }

    long maxPto() {
        long m = 0;
        for (Pipe p : pipes.all()) if (p.mp() != null && p.out() != null && p.mp().liveOut()) m = Math.max(m, metrics.pto(p));
        return m == 0 ? metrics.initialPto() : m;
    }

    /** The largest smoothed RTT of the live outbound pipes. */
    OptionalLong srttMax() {
        long best = outboundRtt.earliest();
        return best == Time.NEVER ? OptionalLong.empty() : OptionalLong.of(-best);
    }

    /** Fails an attachment: reinjection, carrier closed, PIPE_ABANDON unless one was sent, then the last-pipe rule. */
    void failPipe(Pipe p, long code, Throwable cause) {
        failPipe(p, code, cause, cause == null ? null : io.zmux.DirectionHealth.Reason.CARRIER_ERROR);
    }

    private void failPipe(Pipe p, long code, Throwable cause, io.zmux.DirectionHealth.Reason reason) {
        Attach a = p.mp();
        if (a == null || a.health.retired) return;
        if (a.joining()) port.joinFailed();
        p.receipt.fail(cause);
        boolean wasDraining = a.health.out == Attach.OUT_DRAINING || a.health.draining;
        if (p.out() != null && a.health.out != Attach.OUT_FAILED && a.health.out != Attach.OUT_CLOSED) {
            a.health.out = Attach.OUT_FAILED;
            a.health.failures++;
            a.health.failCode = code;
            p.endFirstRtt(cause);
            p.out().lost();
            stats.pipeFailed();
            p.out().fail();
            pipes.changed();
            Shaping.pipeDown(p);
            port.probationFailed(p);
            port.unsettle(p);
            port.reinjectPipe(p);
        }
        if (p.in() != null && a.health.in != Attach.IN_ENDED) {
            a.health.in = Attach.IN_ENDED;
            p.in().end();
        }
        if (reason != null) a.projection.fault(reason);
        port.holdEnded(p);
        ka.pipeFailed(p.id);
        outbox.action(new Action(Action.Kind.ABORT, p.id, 0, Action.DIR_BIDI, cause));
        if (!a.health.abandonSent && !a.health.abandonQueued) {
            a.health.abandonQueued = true;
            a.health.abandonCode = code;
        }
        port.emitPipeState(p);
        port.checkTakeover();
        if (!wasDraining && code != TransportError.PIPE_RESOURCE_LIMIT && a.fate != 0) fateGroupHit(p);
        maybeRetire(p);
        checkLastPipe(cause);
        port.checkLingerDone();
        pipes.wakeWriters();
    }

    /** Marks the other attachments of the same joiner and fate group suspect or probes them (7.1). */
    void fateGroupHit(Pipe p) {
        Attach a = p.mp();
        for (Pipe q : new ArrayList<>(pipes.all())) {
            Attach qa = q.mp();
            if (q == p || qa == null || qa.health.retired || qa.fate != a.fate || qa.joinerLocal != a.joinerLocal) continue;
            if (qa.health.draining || (qa.health.abandonRecv && qa.health.abandonCodeRecv == TransportError.NO_ERROR)) continue;
            if (qa.health.out == Attach.OUT_ACTIVE) {
                if (qa.link.unacked()) {
                    makeSuspect(q);
                } else {
                    requestPing(q, port.now());
                }
            }
        }
    }

    /** Moves an outbound pipe to SUSPECT. */
    void makeSuspect(Pipe p) {
        Attach a = p.mp();
        if (a.health.out != Attach.OUT_ACTIVE) return;
        a.health.out = Attach.OUT_SUSPECT;
        a.health.suspects++;
        a.health.recoveryProbeEnd = 0;
        a.health.recoveryAcked = false;
        a.health.suspectAt = port.now();
        a.health.noSampleAt = port.now();
        a.health.noSample = true;
        port.probationSuspect(p);
        port.unsettle(p);
        port.checkTakeover();
        port.reinjectPipe(p);
        requestPing(p, port.now());
        a.health.suspPing = true;
        port.emitPipeState(p);
        port.suspectedRedundantAck(p);
    }

    /** Removes an attachment gracefully (drain) or abruptly; false when unknown. */
    boolean removePipe(long id, boolean graceful) {
        Pipe p = pipes.get(id);
        if (p == null || p.mp() == null || p.mp().health.retired) return false;
        // A graceful removal needs the carrier.
        if (!graceful || p.mp().handshaking()) {
            p.mp().projection.fault(io.zmux.DirectionHealth.Reason.CANCELLED);
            // Removing a pipe that already failed is no abort of it, nor is a graceful removal of one still joining.
            if (p.receipt.failure() == null && p.mp().health.failCode < 0) {
                if (graceful) p.receipt.remove();
                else p.receipt.abort();
            }
            failPipe(p, TransportError.PIPE_FAILED, null);
        } else startDrain(p);
        return true;
    }

    /** Begins a graceful removal. */
    void startDrain(Pipe p) {
        Attach a = p.mp();
        if (a.health.draining) return;
        a.health.draining = true;
        a.health.drainStart = port.now();
        if (p.out() != null && a.liveOut()) a.health.out = Attach.OUT_DRAINING;
        port.unsettle(p);
        if (!a.health.abandonSent && !a.health.abandonQueued) {
            a.health.abandonQueued = true;
            a.health.abandonCode = TransportError.NO_ERROR;
        }
        port.holdEnded(p);
        port.emitPipeState(p);
        checkDrain(p);
        checkLastPipe(null);
        port.checkLeaving();
        pipes.wakeWriters();
    }

    /** A received PIPE_ABANDON. */
    void peerAbandon(Pipe p, long code) {
        Attach a = p.mp();
        if (a == null || a.health.retired || a.health.abandonRecv) return;
        a.health.abandonRecv = true;
        a.health.abandonRecvAt = port.now();
        a.health.abandonCodeRecv = code;
        if (a.joinerLocal && code == TransportError.PIPE_RESOURCE_LIMIT) {
            a.health.resLimited = true;
            port.refusedForResources();
        }
        if (code == TransportError.NO_ERROR) {
            if (!a.health.draining) startDrain(p);
            checkDrain(p);
        } else {
            if (code != TransportError.PIPE_RESOURCE_LIMIT) code = TransportError.PIPE_FAILED;
            failPipe(p, code, null);
        }
        maybeRetire(p);
    }

    /** Only the existing stall detector can trigger the repair. It needs a
     * return path and another carrier for the retained data. */
    boolean closeRecoveryPending() {
        if (!liveReturn()) return false;
        for (Pipe p : pipes.all()) {
            if (!runsOutboundStall(p) || !p.mp().link.unacked() || !unackedStream(p)) continue;
            int state = p.mp().out();
            if (state != Attach.OUT_ACTIVE && !(state == Attach.OUT_DRAINING && !p.mp().health.drainSuspect)) continue;
            for (Pipe other : pipes.all()) {
                if (other != p && Retention.active(other) && !other.held()) return true;
            }
        }
        return false;
    }

    static boolean unackedStream(Pipe p) {
        if (p.out() == null) return false;
        for (Pipe.OutLane l : p.out().lanes) {
            for (Retained e : l.log) if (e.d.kind() == FrameDesc.Kind.STREAM && !e.reinjected()) return true;
        }
        return false;
    }

    /** Completes a drain. */
    void checkDrain(Pipe p) {
        Attach a = p.mp();
        if (a.health.out != Attach.OUT_DRAINING || !a.health.abandonSent || !a.health.abandonRecv || unackedStream(p)) return;
        a.health.out = Attach.OUT_CLOSED;
        p.endFirstRtt(null);
        p.out().cancelDeadlines();
        port.reinjectPipe(p);
        for (Pipe.OutLane l : p.out().lanes) {
            if (Lanes.shut(l)) {
                outbox.action(new Action(Action.Kind.SHUTDOWN, p.id, l.lane, Action.DIR_OUT));
            }
        }
        if (p.in() != null && a.health.in == Attach.IN_OPEN) {
            a.health.lingerUntil = Time.add(port.now(), port.lingerTimeout());
            a.health.lingering = true;
        }
        port.emitPipeState(p);
        maybeRetire(p);
        checkLastPipe(null);
    }

    void abandonHanded(Pipe p) {
        checkDrain(p);
        maybeRetire(p);
    }

    /** Retires an attachment at the first moment every condition holds. */
    void maybeRetire(Pipe p) {
        Attach a = p.mp();
        if (a == null || a.health.retired) return;
        if (!a.health.abandonSent || !a.health.abandonAcked) return;
        if (!a.health.abandonRecv && !a.health.unilateral) return;
        if (p.out() != null && a.health.out != Attach.OUT_FAILED && a.health.out != Attach.OUT_CLOSED) return;
        if (p.in() != null && a.health.in != Attach.IN_ENDED) return;
        retire(p);
    }

    /** Frees the attachment's state; its ID stays used. */
    void retire(Pipe p) {
        Attach a = p.mp();
        a.health.retired = true;
        p.endFirstRtt(null);
        port.holdEnded(p);
        stateGen++;
        if (!a.joinerLocal && p.id != 0) port.peerIdRetired(p.id);
        outbox.action(new Action(Action.Kind.ABORT, p.id, 0, Action.DIR_BIDI));
        if (ack != null) ack.pipeRetired(p);
        pipes.remove(p);
        port.emitRetired(p);
        checkLastPipe(null);
        if (a.joinerLocal && !a.health.resLimited && !a.handshaking()) port.backoffCleared();
    }

    /** The loss of the last pipe of a direction: suspension with resume, else the session ends with pipes lost. */
    void checkLastPipe(Throwable cause) {
        if (port.isClosing() || port.state() == SessionState.SUSPENDED) return;
        if (metrics.servingDirections() == Action.DIR_BIDI) return;
        if (feat.resume()) {
            port.suspend(cause);
            return;
        }
        SessionError e = SessionError.pipesLost(cause);
        // closeWith sends on every live outbound, including held ones, or closes immediately without one.
        port.closeWith(e, Lifecycle.CloseFrame.of(false, TransportError.NO_VIABLE_PATH, 0, null));
    }

    /** The end of an inbound pipe. */
    void inboundEnded(Pipe p, boolean graceful, Throwable cause) {
        Attach a = p.mp();
        if (a == null || a.health.retired) return;
        boolean expected = graceful && (a.health.abandonRecv || (a.health.abandonSent && a.health.abandonCode == TransportError.NO_ERROR) || a.health.draining);
        ack.ackNow();
        if (expected) {
            a.health.in = Attach.IN_ENDED;
            port.emitPipeState(p);
            maybeRetire(p);
            checkLastPipe(null);
            pipes.wakeWriters();
            return;
        }
        if (graceful || cause instanceof java.io.EOFException || cause == null) {
            failPipe(p, TransportError.PIPE_FAILED, cause, io.zmux.DirectionHealth.Reason.UNEXPECTED_EOF);
        } else {
            failPipe(p, TransportError.PIPE_FAILED, cause);
        }
    }

    /** A failed write on an outbound pipe. */
    void outboundFailed(long id, Throwable cause) {
        Pipe p = pipes.get(id);
        if (p != null && p.mp() != null) failPipe(p, TransportError.PIPE_FAILED, cause);
    }

    /** A joining or SUSPECT outbound attachment became ACTIVE. */
    void activated(Pipe p) {
        p.mp().health.out = Attach.OUT_ACTIVE;
        p.mp().projection.fault(io.zmux.DirectionHealth.Reason.NONE);
    }

    /** A verified Reply opened the inbound direction. */
    void opened(Pipe p) {
        p.mp().health.in = Attach.IN_OPEN;
    }

    /** A verified Reply refused the join: the attachment is retired without any PIPE_ABANDON. */
    void declined(Pipe p) {
        Slot h = p.mp().health;
        h.abandonSent = true;
        h.abandonAcked = true;
        h.resLimited = true;
        p.endFirstRtt(CoreException.joinRefused(p.id));
        p.mp().endHandshake();
        if (p.out() != null) { h.out = Attach.OUT_FAILED; p.out().fail(); pipes.changed(); }
        if (p.in() != null) { h.in = Attach.IN_ENDED; p.in().end(); }
        retire(p);
        outbox.action(new Action(Action.Kind.ABORT, p.id, 0, Action.DIR_BIDI));
    }

    /** A PIPE_PING is owed on the pipe from now on. */
    void requestPing(Pipe p, long now) {
        Slot h = p.mp().health;
        if (h.needPing) return;
        h.needPing = true;
        h.pingSince = now;
    }

    /** A batch that holds a PIPE_PING went out on lane 0, ending at lane position end. */
    void pingRecorded(Pipe p, long end) {
        Seq.first(p.out().lanes).rememberPing(end);
        if (p.mp().health.out == Attach.OUT_ACTIVE && !p.mp().prob.reval()) p.mp().projection.ping(end);
    }

    void recoveryProbeRecorded(Pipe p) {
        p.mp().health.recoveryProbeEnd = p.out().snd.so();
    }

    /** Only a cumulative advance in this suspicion can satisfy recovery. */
    void cumulativeAckAdvanced(Pipe p) {
        Slot h = p.mp().health;
        if (h.out == Attach.OUT_SUSPECT) h.recoveryAcked = true;
    }

    /** A refused control lane may have no bytes waiting and thus no write stall. */
    boolean readyToRecover(Pipe p) {
        Slot h = p.mp().health;
        if (h.out != Attach.OUT_SUSPECT || !h.recoveryAcked) return false;
        var tx = Seq.first(p.out().lanes).tx;
        return !tx.writing() && !tx.notWritable() && writeStall(p) == NO_STALL;
    }

    boolean recoveryProbeAcknowledged(Pipe p) {
        long end = p.mp().health.recoveryProbeEnd;
        return end != 0 && p.out().snd.cum() >= end;
    }

    /**
     * Lane ol's acknowledged position advanced: every PIPE_PING whose record it now covers was answered, each once.
     * PIPE_PING goes on lane 0 only.
     */
    void laneAcked(Pipe p, Pipe.OutLane ol) {
        if (ol.lane == 0) p.mp().health.pingsAnswered += ol.drainAcknowledgedPings();
    }

    /** A probe was sent or its writer can no longer take a slot. */
    void wakeOtherPingWaiters(Pipe source, long now) {
        for (Pipe p : pipes.all()) {
            if (p != source && pingCanCompete(p, now)) {
                pipes.wakeWriters();
                return;
            }
        }
    }

    /** The owed PIPE_PING went out on the pipe; returns whether it is that of a suspicion. */
    boolean pingWritten(Pipe p, long now) {
        Slot h = p.mp().health;
        boolean susp = h.suspPing;
        h.needPing = false;
        h.suspPing = false;
        h.pingsSent++;
        h.lastPing = now;
        h.probeDraw = Double.NaN; // the next wait is drawn anew
        h.probeHold = -1;
        pingCount = pingTimes.length - pingSlots(now) + 1;
        pingTimes[pingIdx] = now;
        pingIdx = (pingIdx + 1) % pingTimes.length;
        wakeOtherPingWaiters(p, now);
        return susp;
    }

    /** The queued PIPE_ABANDON about q was written; returns whether it is the first one sent. */
    boolean abandonWritten(Pipe q) {
        Slot h = q.mp().health;
        h.abandonQueued = false;
        if (h.abandonSent) return false;
        h.abandonSent = true;
        return true;
    }

    /** The PIPE_ABANDON about p was acknowledged. */
    void abandonAcked(Pipe p) {
        Slot h = p.mp().health;
        h.abandonAcked = true;
        h.ackedAbandonAt = port.now();
        maybeRetire(p);
    }

    void cancelAbandonRepeat(Pipe p) {
        if (p.mp().health.abandonSent) p.mp().health.abandonQueued = false;
    }

    /** The PIPE_ABANDON about p was lost: it is queued again unless already acknowledged. */
    void abandonLost(Pipe p) {
        Slot h = p.mp().health;
        if (!h.abandonAcked) h.abandonQueued = true;
    }

    /** Fails the pipe without owing a PIPE_ABANDON for it (displacement while suspended). */
    void failWithoutAbandon(Pipe p, long code) {
        p.mp().health.abandonSent = true;
        p.receipt.abort();
        failPipe(p, code, null);
    }

    /** The failure-detection and removal state of one attachment. */
    static final class Slot {
        private int out;
        private int in;
        private volatile boolean retired;
        private boolean countedInbound;
        private TimerHeap.Entry rttKey;
        private SilenceDeadline silence;
        private boolean draining;
        private boolean drainSuspect;
        private long drainStart;
        private boolean lingering;
        private long lingerUntil;
        private long suspectAt, recoveryProbeEnd;
        private boolean recoveryAcked;
        private long deliveryGeneration = -1;
        private long deliveredAt;
        private long deliveredCost;
        private boolean noSample;
        private long noSampleAt;
        private boolean resLimited;
        private boolean abandonSent;
        private boolean abandonQueued;
        private long abandonCode;
        private boolean abandonAcked;
        private boolean abandonRecv;
        private long abandonRecvAt;
        private long abandonCodeRecv;
        private boolean unilateral;
        private long ackedAbandonAt;
        private long suspects;
        private long failures;
        private boolean needPing;
        /** The pending PIPE_PING is that of a suspicion. */
        private boolean suspPing;
        private long pingSince;
        private long pingsSent;
        private long lastPing;
        private long pingsAnswered;
        /** Why the attachment failed: the transport error code, -1 before. */
        private long failCode = -1;
        /** The uniform draw of the current probe wait; NaN: not drawn yet. */
        private double probeDraw = Double.NaN;
        /** H_p of the current probe wait, taken when the wait started; -1: not taken yet. */
        private long probeHold = -1;

        Slot(int out, int in) {
            this.out = out;
            this.in = in;
        }

        int out() {
            return out;
        }

        int in() {
            return in;
        }

        boolean retired() {
            return retired;
        }

        boolean draining() {
            return draining;
        }

        boolean drainSuspect() {
            return drainSuspect;
        }

        long drainStart() {
            return drainStart;
        }

        boolean lingering() {
            return lingering;
        }

        long lingerUntil() {
            return lingerUntil;
        }

        long suspectAt() {
            return suspectAt;
        }

        boolean noSample() {
            return noSample;
        }

        long noSampleAt() {
            return noSampleAt;
        }

        boolean resLimited() {
            return resLimited;
        }

        boolean abandonSent() {
            return abandonSent;
        }

        boolean abandonQueued() {
            return abandonQueued;
        }

        /** Drops a queued, unsent PIPE_ABANDON: the attachment was displaced (MULTIPATH.md Section 5.4). */
        void dropQueuedAbandon() {
            abandonQueued = false;
        }

        long abandonCode() {
            return abandonCode;
        }

        boolean abandonAcked() {
            return abandonAcked;
        }

        boolean abandonRecv() {
            return abandonRecv;
        }

        long abandonRecvAt() {
            return abandonRecvAt;
        }

        long abandonCodeRecv() {
            return abandonCodeRecv;
        }

        boolean unilateral() {
            return unilateral;
        }

        long ackedAbandonAt() {
            return ackedAbandonAt;
        }

        long suspects() {
            return suspects;
        }

        long failures() {
            return failures;
        }

        boolean needPing() {
            return needPing;
        }

        long pingSince() {
            return pingSince;
        }

        long pingsAnswered() {
            return pingsAnswered;
        }

        long failCode() {
            return failCode;
        }

        long pingsSent() {
            return pingsSent;
        }
    }
}
