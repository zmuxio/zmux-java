package io.zmux.internal.core;

import io.zmux.internal.util.Seq;
import io.zmux.internal.wire.FrameEncoder;
import io.zmux.internal.wire.FrameKind;
import io.zmux.internal.wire.PipeStatus;
import io.zmux.internal.wire.TransportError;
import io.zmux.internal.wire.VarInt;
import io.zmux.internal.wire.WireException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

/**
 * Tiers, usability and the tier gate, saturation reports, the standby takeover and PIPE_STATUS settings
 *.
 */
public final class Tiers {
    /** What Tiers asks of the rest of the path layer and the session. */
    interface Port {
        /** See {@link Probation}. */
        void dropProbation(Pipe p);

        /** Re-evaluates suspension or resumption when the set of holders changes. */
        void holdChanged();

        /** See {@link HoldSettle}: the local hold of p was set or released. */
        void localHoldChanged(Pipe p);

        /** The usable capacity may have changed (quality floor). */
        void capacityChanged();

        /** Queues an event (with the session's quality floor check). */
        void emit(Event e);

        /** The session clock. */
        long now();

        /** The session's current scheduling policy. */
        CoreConfig.Policy policy();

        /** See {@link PathScheduler}. */
        void pickChanged();

        /** See {@link Probation}. */
        long probationBase(Pipe p);

        /** See {@link Joins}. */
        boolean untaken(long id);
    }

    static final long SATURATION_EVERY = Time.SECOND;
    static final int STATUS_OWED_MAX = 8;

    private final Port port;
    private final CoreConfig cfg;
    private final ConnFlow conn;
    private final StreamScheduler sched;
    private final PipeTable pipes;
    private final PathMetrics metrics;
    private final StreamScheduler.Iter iter = new StreamScheduler.Iter();
    private TierAges tierSince = new TierAges();
    private TierAges scratch = new TierAges();
    private final ArrayList<SatReport> satRep = new ArrayList<>(0);
    private final Gate gateBuf = new Gate();
    private long ageAt = Time.NEVER, saturationAt = Time.NEVER;
    private long gateBuilds;

    Tiers(CoreConfig cfg, ConnFlow conn, StreamScheduler sched, PipeTable pipes, PathMetrics metrics, Port port) {
        this.port = port;
        this.cfg = cfg;
        this.conn = conn;
        this.sched = sched;
        this.pipes = pipes;
        this.metrics = metrics;
    }

    static final class SatReport {
        final long prio;
        private boolean sat;
        private long at;

        SatReport(long prio, boolean sat, long at) {
            this.prio = prio;
            this.sat = sat;
            this.at = at;
        }
    }

    /** One usable tier of a gate. */
    static final class TierInfo {
        private long prio;
        long prio() { return prio; }
        private int lo;
        private int hi;
        private Pipe active;
        Pipe active() { return active; }
        private double q;
        private double r;
        private boolean sat;
        boolean sat() { return sat; }
    }

    /** The tier gate at one decision; reused scratch storage. */
    static final class Gate {
        private int usable;
        final ArrayList<Pipe> pipes = new ArrayList<>(4);
        final ArrayList<TierInfo> tiers = new ArrayList<>(2);
        private final ArrayList<TierInfo> spare = new ArrayList<>(2);
        private int last;
        int last() { return last; }
        private int fed;

        TierInfo newTier() {
            TierInfo t = spare.isEmpty() ? new TierInfo() : Seq.removeLast(spare);
            tiers.add(t);
            return t;
        }

        void clear() {
            pipes.clear();
            spare.addAll(tiers);
            tiers.clear();
        }

        int tierOf(Pipe p) {
            long pr = p.mp().effPrio();
            for (int i = 0; i < tiers.size(); i++) if (tiers.get(i).prio == pr) return i;
            return -1;
        }

        List<Pipe> tierPipes(int i) {
            TierInfo t = tiers.get(i);
            return pipes.subList(t.lo, t.hi);
        }
    }

    boolean gateUsable(Gate g, Pipe p) {
        return classUsable(g.usable, p);
    }

    /** Eligible: usable, in an eligible tier. */
    boolean admits(Gate g, Pipe p) {
        if (!gateUsable(g, p)) return false;
        int i = g.tierOf(p);
        return i >= 0 && i <= g.last;
    }

    private static final int HOLD_RETURNING = 8;

    boolean classUsable(int usable, Pipe p) {
        return FrameClass.DATA.maySend(p) && p.mp() != null && !p.activeHeld()
                && p.mp().effStandby() == ((usable & 1) != 0)
                && ((usable & HOLD_RETURNING) == 0 || !p.mp().projection.outboundHeld())
                && metrics.pipeUsable(p, (usable & 2) != 0);
    }

    /** Class bits: standby 1, allow probation/revalidation 2, usable 4, defer failback 8. */
    int usableClass() {
        // Each set has one bit for regular paths and one for standby paths. A returning
        // path waits for stability only while a settled alternative can carry the data.
        int active = 0, confirmed = 0, ready = 0;
        boolean settled = false;
        for (Pipe p : pipes.all()) {
            if (!FrameClass.DATA.maySend(p) || p.activeHeld() || !metrics.pipeUsable(p, true)) continue;
            Attach a = p.mp();
            int bit = a.effStandby() ? 2 : 1;
            active |= bit;
            if (a.prob.probOn() || a.prob.reval()) continue;
            confirmed |= bit;
            if (!a.projection.outboundHeld()) ready |= bit;
            var health = a.projection.snapshot();
            if (health != null && health.send().settled()) settled = true;
        }
        if (active == 0) return 0;
        int preferred = settled ? ready : confirmed;
        if (preferred == 0) return 4 | 2 | (active == 2 ? 1 : 0);
        return 4 | (settled ? HOLD_RETURNING : 0) | (preferred == 2 ? 1 : 0);
    }

    /** Works out the gate now; null when no pipe is usable. */
    Gate buildGate() { return buildGate(gateBuf); }

    Gate buildGate(Gate g) {
        if (cfg.test().enabled()) gateBuilds++;
        int c = usableClass();
        if ((c & 4) == 0) return null;
        g.clear();
        g.usable = c;
        for (Pipe p : pipes.all()) if (classUsable(g.usable, p)) g.pipes.add(p);
        g.pipes.sort((a, b) -> Long.compareUnsigned(a.mp().effPrio(), b.mp().effPrio()));
        boolean sa = port.policy() == CoreConfig.Policy.SESSION_AFFINITY;
        for (int lo = 0; lo < g.pipes.size(); ) {
            long pr = g.pipes.get(lo).mp().effPrio();
            Pipe active = g.pipes.get(lo);
            long aOwd = metrics.owd(active);
            int hi = lo + 1;
            while (hi < g.pipes.size() && g.pipes.get(hi).mp().effPrio() == pr) {
                long o = metrics.owd(g.pipes.get(hi));
                if (o < aOwd) {
                    active = g.pipes.get(hi);
                    aOwd = o;
                }
                hi++;
            }
            TierInfo t = g.newTier();
            t.prio = pr;
            t.lo = lo;
            t.hi = hi;
            t.active = active;
            t.q = t.r = 0;
            t.sat = false;
            if (sa) {
                t.q = metrics.queueBytes(active);
                t.r = metrics.rateOf(active);
            } else {
                for (int k = lo; k < hi; k++) {
                    t.q += metrics.queueBytes(g.pipes.get(k));
                    t.r += metrics.rateOf(g.pipes.get(k));
                }
            }
            lo = hi;
        }
        g.last = g.fed = 0;
        if (g.tiers.size() == 1) return g;
        waitingData();
        double offered = wdX;
        long d = cfg.overflowDelay();
        for (int i = 0; i < g.tiers.size(); i++) {
            TierInfo t = g.tiers.get(i);
            boolean drain = (t.q + offered) > t.r * d / 1e9;
            boolean aged = false;
            if (wdHas) {
                long since = wdOldest;
                if (i > 0) {
                    long e = eligibleSince(t.prio);
                    if (e == Long.MIN_VALUE) since = port.now();
                    else if (e > since) since = e;
                }
                aged = Time.sub(port.now(), since) >= d;
            }
            t.sat = drain || aged;
            g.last = i;
            if (offered > 0) g.fed = i;
            double room = t.r * d / 1e9 - t.q;
            if (room > 0) offered = Math.max(0, offered - room);
            if (!t.sat) break;
        }
        return g;
    }

    /** Whether an eligible pipe takes new data now (a tier eligible only by age takes data while no better pipe can). */
    boolean takes(Gate g, Pipe p) {
        if (!admits(g, p)) return false;
        int ti = g.tierOf(p);
        if (ti <= g.fed) return true;
        for (int i = 0; i < ti; i++) {
            if (port.policy() == CoreConfig.Policy.SESSION_AFFINITY) {
                if (metrics.open(g.tiers.get(i).active)) return false;
                continue;
            }
            for (Pipe q : g.tierPipes(i)) if (metrics.open(q)) return false;
        }
        return true;
    }

    long eligibleSince(long prio) {
        for (int i = 0; i < tierSince.size; i++) {
            if (tierSince.priorities[i] == prio) return tierSince.since[i];
        }
        return Long.MIN_VALUE;
    }

    private static final class TierAges {
        private long[] priorities = new long[0], since = new long[0];
        private int size;

        void add(long priority, long at) {
            if (size == priorities.length) {
                int capacity = Math.max(2, size * 2);
                priorities = java.util.Arrays.copyOf(priorities, capacity);
                since = java.util.Arrays.copyOf(since, capacity);
            }
            priorities[size] = priority;
            since[size++] = at;
        }
    }

    /** Records since when each eligible tier is eligible and reports saturation changes. */
    void refreshTiers(Gate g) {
        long now = port.now();
        scratch.size = 0;
        if (g != null) {
            for (int i = 0; i <= g.last; i++) {
                long pr = g.tiers.get(i).prio;
                long since = eligibleSince(pr);
                scratch.add(pr, since == Long.MIN_VALUE ? now : since);
            }
        }
        TierAges previous = tierSince;
        tierSince = scratch;
        scratch = previous;
        reportSaturation(g);
        ageAt = Time.NEVER;
        if (g != null && g.tiers.size() > 1 && wdHas) {
            long delay = cfg.overflowDelay();
            ageAt = future(ageAt, Time.add(wdOldest, delay), now);
            for (int i = 0; i < tierSince.size; i++) {
                ageAt = future(ageAt, Time.add(Math.max(wdOldest, tierSince.since[i]), delay), now);
            }
        }
        saturationAt = Time.NEVER;
        for (SatReport report : satRep) {
            saturationAt = future(saturationAt, Time.add(report.at, SATURATION_EVERY), now);
        }
    }

    void reportSaturation(Gate g) {
        if (g != null) {
            for (int i = 0; i <= g.last; i++) {
                TierInfo t = g.tiers.get(i);
                boolean found = false;
                for (SatReport r : satRep) {
                    if (r.prio != t.prio) continue;
                    found = true;
                    if (r.sat != t.sat && port.now() >= Time.add(r.at, SATURATION_EVERY)) {
                        r.sat = t.sat;
                        r.at = port.now();
                        port.emit(Event.tierSaturation(t.prio, t.sat));
                    }
                }
                if (!found && t.sat) {
                    satRep.add(new SatReport(t.prio, true, port.now()));
                    port.emit(Event.tierSaturation(t.prio, true));
                }
            }
        }
        for (Iterator<SatReport> it = satRep.iterator(); it.hasNext(); ) {
            SatReport r = it.next();
            boolean seen = false;
            if (g != null) for (int i = 0; i <= g.last && i < g.tiers.size(); i++) if (g.tiers.get(i).prio == r.prio) { seen = true; break; }
            if (seen) continue;
            if (r.sat) port.emit(Event.tierSaturation(r.prio, false));
            it.remove();
        }
    }

    private static long future(long current, long candidate, long now) {
        return candidate > now ? Math.min(current, candidate) : current;
    }

    /** The next eligibility transition or end of a saturation report's coalescing interval. */
    long tierDeadline() {
        return sched.isEmpty() ? saturationAt : Math.min(ageAt, saturationAt);
    }

    boolean onTimeout(long now) {
        long deadline = tierDeadline();
        if (deadline == Time.NEVER || deadline > now) return false;
        refreshTiers(buildGate());
        return !sched.isEmpty() && tierSince.size > 1;
    }

    long gateBuilds() { return gateBuilds; }

    private long wdX;

    private long wdOldest;

    private boolean wdHas;

    /** X of the most-preferred tier and the age of its oldest byte (into wdX, wdOldest, wdHas). */
    void waitingData() {
        long fresh = 0, lost = 0, oldest = 0;
        boolean has = false;
        StreamScheduler.Iter it = iter.reset(sched);
        for (Stream st = it.next(); st != null; st = it.next()) {
            StreamSend.SendPart sp = st.snd;
            long resend = sp.mps() == null ? 0 : sp.mps().ret.history.resendBytes();
            lost += resend;
            long r = metrics.readyBytes(st);
            if (r == 0 && resend == 0) continue;
            fresh += r;
            long w = sp.waitAt();
            if (sp.wwait() && sp.wwaitAt() < w) w = sp.wwaitAt();
            if (sp.creditAt() > w) w = sp.creditAt();
            if (conn.creditAt() > w) w = conn.creditAt();
            if (!has || w < oldest) {
                oldest = w;
                has = true;
            }
        }
        long room = conn.room();
        wdX = Math.min(fresh, room) + lost;
        wdOldest = oldest;
        wdHas = has;
    }

    /** Tier settings of an attachment; null fields stay. */
    public record PipeSettings(Long sendPriority, Boolean sendStandby, boolean clearSendPriority, boolean clearSendStandby, Long recvPriority, Boolean recvStandby, Long weight, Long probation, Boolean hold) {
        public static Builder builder() { return new Builder(); }

        /** A builder holding these values. */
        public Builder toBuilder() {
            Builder b = new Builder();
            b.sendPriority = sendPriority;
            b.sendStandby = sendStandby;
            b.clearSendPriority = clearSendPriority;
            b.clearSendStandby = clearSendStandby;
            b.recvPriority = recvPriority;
            b.recvStandby = recvStandby;
            b.weight = weight;
            b.probation = probation;
            b.hold = hold;
            return b;
        }

        /** Collects the values of a {@link PipeSettings}; every setter returns the builder. */
        public static final class Builder {
            private Long sendPriority;
            private Boolean sendStandby;
            private boolean clearSendPriority;
            private boolean clearSendStandby;
            private Long recvPriority;
            private Boolean recvStandby;
            private Long weight;
            private Long probation;
            private Boolean hold;

            private Builder() { }

            public PipeSettings build() { return new PipeSettings(sendPriority, sendStandby, clearSendPriority, clearSendStandby, recvPriority, recvStandby, weight, probation, hold); }

            public Builder hold(boolean v) { hold = v; return this; }

            public Builder sendPriority(Long v) { sendPriority = v; return this; }

            public Builder sendStandby(Boolean v) { sendStandby = v; return this; }

            public Builder clearSendPriority(boolean v) { clearSendPriority = v; return this; }

            public Builder clearSendStandby(boolean v) { clearSendStandby = v; return this; }

            public Builder recvPriority(Long v) { recvPriority = v; return this; }

            public Builder recvStandby(Boolean v) { recvStandby = v; return this; }

            public Builder weight(Long v) { weight = v; return this; }

            /** Negative: the session default; 0 disables. */
            public Builder probation(Long v) { probation = v; return this; }
        }
    }

    /** Applies tier settings; false when the pipe is unknown. */
    boolean setPipe(long id, PipeSettings o) {
        Pipe p = pipes.get(id);
        if (p == null || p.mp() == null || p.mp().health.retired()) return false;
        Attach a = p.mp();
        long bp = a.effPrio();
        boolean bs = a.effStandby();
        long bw = a.tier.weight;
        boolean wasProbation = a.prob.probOn();
        if (o.sendPriority != null) a.tier.sendPrio = o.sendPriority;
        else if (o.clearSendPriority) a.tier.sendPrio = null;
        if (o.sendStandby != null) a.tier.sendStandby = o.sendStandby;
        else if (o.clearSendStandby) a.tier.sendStandby = null;
        if (o.weight != null) a.tier.weight = o.weight;
        boolean req = false;
        // A changed request goes to the peer; one equal to the request in force sends nothing.
        if (o.recvPriority != null && a.tier.recvPrio != o.recvPriority) {
            a.tier.recvPrio = o.recvPriority;
            req = true;
        }
        if (o.recvStandby != null && a.tier.recvStandby != o.recvStandby) {
            a.tier.recvStandby = o.recvStandby;
            req = true;
        }
        if (o.probation != null) {
            a.tier.probOpt = o.probation;
            if (port.probationBase(p) < 0) port.dropProbation(p);
        }
        boolean holdChanged = o.hold != null && p.setLocalHold(o.hold);
        boolean changedRequest = holdChanged || (req && !p.holdLocal());
        if (wasProbation != a.prob.probOn()) port.capacityChanged();
        if (a.effPrio() != bp || a.effStandby() != bs || a.tier.weight != bw) {
            emitPriority(p, false);
            port.pickChanged();
        }
        checkTakeover(changedRequest ? p : null);
        pipes.wakeWriters();
        if (holdChanged) {
            publishHold(p);
            port.localHoldChanged(p);
        }
        return true;
    }

    /** Reports the effective outbound settings of p; peer: the peer's request changed them, else a local setting. */
    void emitPriority(Pipe p, boolean peer) {
        if (p.out() == null) return;
        port.emit(Event.pipePriority(p.id, p.carrier(), p.mp().effPrio(), p.mp().effStandby(), p.mp().tier.weight, peer));
    }

    private void publishHold(Pipe p) {
        port.pickChanged();
        if (!p.activeHeld()) port.emit(Event.pipeHold(p));
        port.holdChanged();
    }

    /** Current status of the request for the peer's outbound direction. */
    static int requestedStatus(Pipe p) {
        if (p.holdLocal()) return PipeStatus.HELD;
        Slot tier = p.mp().tier;
        return tier.recvStandby && !tier.takeover ? PipeStatus.STANDBY : PipeStatus.AVAILABLE;
    }

    /** Queues the current request for the peer's outbound direction as a new PIPE_STATUS. */
    void requestStatus(Pipe p) {
        Attach a = p.mp();
        if (p.in() == null) return;
        a.tier.statusSeq++;
        a.tier.statusHeld |= a.handshaking();
        if (a.tier.statusQ.size() >= STATUS_OWED_MAX) Seq.removeFirst(a.tier.statusQ);
        a.tier.statusQ.add(new long[] {a.tier.statusSeq, requestedStatus(p), a.tier.recvPrio});
        pipes.wakeWriters();
    }

    /** Re-queues the latest request after its frame was lost. */
    void statusLost(Pipe p, long seq) {
        Attach a = p.mp();
        if (seq != a.tier.statusSeq) return;
        for (long[] r : a.tier.statusQ) if (r[0] == seq) return;
        a.tier.statusQ.add(new long[] {seq, requestedStatus(p), a.tier.recvPrio});
        pipes.wakeWriters();
    }

    /** The peer's request for the local outbound direction. */
    void onPipeStatus(io.zmux.internal.wire.Frame f) throws WireException {
        Pipe q = pipes.get(f.pipeId);
        if (q == null) {
            if (port.untaken(f.pipeId)) {
                throw WireException.withDetails(TransportError.PROTOCOL_VIOLATION, "PIPE_STATUS for an untaken pipe ID", "pipe", f.pipeId);
            }
            return;
        }
        Attach a = q.mp();
        if (a == null || a.health.retired() || q.out() == null || f.seq <= a.tier.peerSeq) return;
        long bp = a.effPrio();
        boolean bs = a.effStandby();
        a.tier.peerSeq = f.seq;
        boolean holdPeer = f.status == PipeStatus.HELD;
        boolean holdChanged = q.setPeerHold(holdPeer);
        if (!holdPeer) setPeerRequest(a, f.priority, f.status == PipeStatus.STANDBY);
        if (a.effPrio() != bp || a.effStandby() != bs) emitPriority(q, true);
        checkTakeover();
        pipes.wakeWriters();
        if (holdChanged) publishHold(q);
    }

    /** The standby takeover. */
    void checkTakeover() { checkTakeover(null); }

    /** Publishes an explicit host request and any resulting takeover as one status per attachment. */
    private void checkTakeover(Pipe changedRequest) {
        int c = usableClass();
        boolean ok = (c & 4) != 0, standby = (c & 1) != 0, probOk = (c & 2) != 0;
        for (Pipe p : pipes.all()) {
            Attach a = p.mp();
            if (a == null || a.health.retired()) continue;
            boolean available = FrameClass.DATA.maySend(p);
            // A peer hold alone does not change our last advertised request. Reconcile it on release.
            if (!available && p != changedRequest) continue;
            boolean want = available && a.tier.recvStandby && a.effStandby() && ok && standby && metrics.pipeUsable(p, probOk);
            if (want == a.tier.takeover && p != changedRequest) continue;
            a.tier.takeover = want;
            requestStatus(p);
        }
    }

    boolean writeStatus(RecordWriter w, Pipe q) {
        Attach qa = q.mp();
        while (!qa.tier.statusQ.isEmpty()) {
            long[] r = Seq.first(qa.tier.statusQ);
            long id = q.id, seq = r[0], st = r[1], prio = r[2];
            int n = 4 + VarInt.length(id) + VarInt.length(seq) + VarInt.length(st) + VarInt.length(prio);
            if (!w.trackedFrame(n, seq <= qa.tier.statusWritten, bb -> FrameEncoder.pipeStatus(bb, id, seq, st, prio),
                    new FrameDesc(FrameDesc.Kind.STATUS, false, false, id, 0, 0, seq))) return false;
            qa.tier.statusWritten = Math.max(qa.tier.statusWritten, seq);
            Seq.removeFirst(qa.tier.statusQ);
        }
        qa.tier.statusHeld = false;
        return true;
    }

    /** Whether q's PIPE_STATUS may go out on p: the attachment is ACTIVE, and a change made while JOINING goes on the attachment itself. */
    boolean statusReady(Pipe q, Pipe p) {
        Attach qa = q.mp();
        if (qa == null || qa.tier.statusQ.isEmpty() || qa.health.retired() || q.in() == null
                || qa.health.in() != Attach.IN_OPEN || qa.handshaking()
                || !FrameClass.maySend(p, FrameKind.PIPE_STATUS, q.id)) return false;
        boolean ownOutbound = q.out() != null && qa.liveOut() && FrameClass.maySend(q, FrameKind.PIPE_STATUS, q.id);
        if (qa.tier.statusHeld && ownOutbound) return q == p;
        int usable = usableClass();
        if ((usable & 4) != 0) return classUsable((usable & ~1) | (p.mp().effStandby() ? 1 : 0), p);
        // Without a usable path send on the subject itself, if it has a surviving outbound direction.
        return !ownOutbound || q == p;
    }

    /** The tier options of a local join. */
    static void initLocal(Attach a, Joins.JoinOptions o) {
        Slot t = a.tier;
        if (o.probation() != null) t.probOpt = o.probation();
        t.weight = o.weight();
        t.sendPrio = o.sendPriority();
        t.sendStandby = o.sendStandby();
        t.recvPrio = o.recvPriority();
        t.recvStandby = o.recvStandby();
    }

    /** Installs the underlying request from the Hello or a non-held PIPE_STATUS. */
    static void setPeerRequest(Attach a, long prio, boolean standby) {
        a.tier.peerPrio = prio;
        a.tier.peerStandby = standby;
    }

    /** The tier options and PIPE_STATUS state of one attachment. */
    static final class Slot {
        private Long sendPrio;
        private Boolean sendStandby;
        /** -1 until the peer supplies its first priority/standby request. */
        private long peerPrio = -1;
        private boolean peerStandby;
        private long peerSeq;
        private long recvPrio;
        private boolean recvStandby;
        private long statusSeq, statusWritten;
        private final ArrayList<long[]> statusQ = new ArrayList<>(0);
        private boolean statusHeld;
        private long weight = 1;
        private boolean takeover;
        private long probOpt = -1;

        Slot() {
        }

        Long sendPrio() {
            return sendPrio;
        }

        Boolean sendStandby() {
            return sendStandby;
        }

        long peerPrio() {
            return Math.max(0, peerPrio);
        }

        boolean peerStandby() {
            return peerStandby;
        }

        boolean hasPeerRequest() {
            return peerPrio >= 0;
        }

        long recvPrio() {
            return recvPrio;
        }

        boolean recvStandby() {
            return recvStandby;
        }

        long statusSeq() {
            return statusSeq;
        }

        ArrayList<long[]> statusQ() {
            return statusQ;
        }

        long weight() {
            return weight;
        }

        boolean takeover() {
            return takeover;
        }

        long probOpt() {
            return probOpt;
        }
    }
}
