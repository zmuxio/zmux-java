package io.zmux.internal.core;

import io.zmux.internal.util.Seq;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;

/**
 * The session's pipes: an ordered list (attachment order, which every scan over the pipes
 * follows) and an index by pipe ID. Owned by the session's loop; carrier commands and
 * wake-ups go through the {@link Outbox}.
 */
public final class PipeTable {
    private final ArrayList<Pipe> list = new ArrayList<>(1);
    /** Record shaping; null until a shaper is set. */
    private Shaping shaping;

    Shaping shaping() { return shaping; }

    /** Installs record shaping (the session, once). */
    void shaping(Shaping s) { shaping = s; }
    /** The directions awaiting credit that may go on any pipe. */
    final CreditHold creditHold = new CreditHold();
    private final LongMap<Pipe> byId = new LongMap<>(Pipe[]::new, 4);
    // Publish structural changes only. No copying on the record or statistics paths.
    private volatile List<Pipe> published = List.of();

    java.util.Optional<io.zmux.MemberId> memberOf(io.zmux.PipeId id) {
        var pipes = published;
        for (int i = pipes.size() - 1; i >= 0; i--) {
            var pipe = pipes.get(i);
            if (pipe.id != id.value()) continue;
            if (pipe.mp() != null && pipe.mp().retired()) break;
            return java.util.Optional.of(pipe.member().id());
        }
        return java.util.Optional.empty();
    }

    private final Outbox outbox;

    private final java.util.function.LongConsumer carrierReplaced;

    PipeTable(Outbox outbox, java.util.function.LongConsumer carrierReplaced) {
        this.outbox = outbox;
        this.carrierReplaced = carrierReplaced;
    }

    /** The pipe with the ID, or null. */
    Pipe get(long id) {
        return byId.get(id);
    }

    /** Every pipe in attachment order; change it only through {@link #add} and {@link #remove}. */
    List<Pipe> all() {
        return list;
    }

    /** Moves on every change to the pipes, their outbound lanes or a pipe's outbound failure: what a scan over them depends on. */
    private int version;

    /** The pipe set's change count; equal across two reads exactly when no pipe, outbound lane or outbound direction came, went or failed. */
    int version() { return version; }

    /** An outbound lane joined a pipe, or a pipe's outbound direction failed. */
    void changed() { version++; }

    private long nextMember;

    SessionCapacity.Member member(String candidate, int expected, int attachments) {
        if (nextMember == -1L) throw new IllegalStateException("member IDs exhausted");
        return new SessionCapacity.Member(new io.zmux.MemberId(++nextMember), candidate, expected, attachments);
    }

    void add(Pipe p) {
        if (p.member() == null) {
            p.member(member("", SessionCapacity.configuredDirections(p), 1));
        }
        p.member().joined(io.zmux.PipeId.of(p.id));
        version++;
        inputEpoch++;
        list.add(p);
        Pipe previous = byId.get(p.id);
        if (previous != null) {
            Shaping.pipeDown(previous);
            retireHistory(previous);
        }
        byId.put(p.id, p);
        published = List.copyOf(list);
        if (shaping != null && p.out() != null) shaping.of(p);
    }

    /** Moves attached pipes to one member. The renewed list shows {@link #memberOf} readers the change. */
    void regroup(List<Pipe> pipes, SessionCapacity.Member member) {
        for (Pipe pipe : pipes) pipe.member(member);
        published = List.copyOf(list);
    }

    void remove(Pipe p) {
        Shaping.pipeDown(p);
        version++;
        inputEpoch++;
        list.remove(p);
        published = List.copyOf(list);
        retireHistory(p);
        if (byId.get(p.id) == p) byId.remove(p.id);
        if (!goneW.isEmpty()) goneW.wakeEvery(outbox);
    }

    void clear() {
        version++;
        for (Pipe pipe : list) retireHistory(pipe);
        list.clear();
        published = List.of();
        byId.clear();
        if (!goneW.isEmpty()) goneW.wakeEvery(outbox);
    }

    /** Releases lane and quality history while retaining terminal pipe snapshots. */
    void releaseHistory() {
        for (Pipe pipe : list) retireHistory(pipe);
    }

    private static void retireHistory(Pipe pipe) {
        if (pipe.in() != null) {
            if (pipe.in().quality() != null) pipe.in().quality().evidence.clear();
            for (var lane : pipe.in().lanes) if (lane.timing() != null) lane.timing().clear();
        }
        if (pipe.out() == null) return;
        pipe.out().cancelDeadlines();
        pipe.out().snd.clearHistory();
        pipe.out().snd.qualityEvidence.clear();
        for (Pipe.OutLane lane : pipe.out().lanes) lane.retire();
    }

    /** The waiters for a pipe's removal. */
    private final WaitList goneW = new WaitList();

    /** Registers w until the next removal of a pipe. */
    void waitRemoved(Waiter w) { goneW.add(w); }

    /** Withdraws a registration of {@link #waitRemoved}. */
    void cancelRemovedWait(Waiter w) { goneW.remove(w); }

    /** Attaches pipe 0 in both directions; the driver then polls it for the first record. */
    public void attachBootstrap(CarrierInfo in, CarrierInfo out) {
        attachBootstrap(in, out, null);
    }

    void attachBootstrap(CarrierInfo in, CarrierInfo out, OutputObservation observation) {
        Pipe p = new Pipe(0, bootstrapIn(), new Pipe.OutDir(out), null, out.kind());
        p.label(out.label() != null ? out.label() : in != null ? in.label() : null);
        p.variant(out.variant());
        if (observation != null) p.wireObservation(observation);
        add(p);
    }

    /** The bootstrap pipe's inbound side: its first record carries the peer's transport parameters. */
    private static Pipe.InDir bootstrapIn() {
        return new Pipe.InDir(new Pipe.InLane(0, true, false));
    }

    // ---- wake-ups ----

    private Runnable sharedWriter;

    /** Registers the host's shared-work notification. The notification does not run IO. */
    public void sharedWriter(Runnable ready) {
        sharedWriter = ready;
    }

    /** One attachment's reservation identity, invalidated on replacement. */
    public static final class Writer implements AutoCloseable {
        private final Runnable changed;
        private final Runnable channel;
        private Runnable record;

        Writer(Runnable changed, Runnable record, Runnable channel) {
            this.changed = changed;
            this.record = record;
            this.channel = channel;
        }

        public boolean current() { return record != null; }

        void changed() { if (current()) changed.run(); }
        void record() { if (current()) record.run(); }
        void channel() { if (current()) channel.run(); }

        void invalidate() { record = null; }

        @Override public void close() { invalidate(); }
    }

    /** Registers the writer of an outbound lane. */
    public Writer writer(long id, long lane, Runnable record, Runnable channel) {
        Pipe p = get(id);
        Pipe.OutLane l = p == null || p.out() == null ? null : p.out().lane(lane);
        Writer writer = new Writer(this::wakeWriters, record, channel);
        if (l != null) l.writer(writer);
        else writer.invalidate();
        return writer;
    }

    /** Publishes session-wide work, coalesced by the host until a writer can claim it. */
    void wakeWriters() {
        if (sharedWriter != null) sharedWriter.run();
    }

    /** Wakes the writers of every lane of an outbound pipe. */
    void wake(Pipe p) {
        for (Pipe.OutLane lane : p.out().lanes) lane.requestWrite();
    }

    /** Wakes the writers of a pipe (a carrier was attached). */
    public void wakeWriters(long id) {
        Pipe p = get(id);
        if (p != null && p.out() != null) wake(p);
    }

    // ---- carriers ----

    /** The number of attachments. */
    public int count() { return list.size(); }

    /** The attachments' IDs. */
    public void ids(List<Long> dst) {
        for (Pipe p : list) dst.add(p.id);
    }

    /** The open outbound lanes of a pipe, lane 0 first. */
    public void outLanes(long pipeId, List<Long> dst) {
        Pipe p = get(pipeId);
        if (p == null || p.out() == null) return;
        for (Pipe.OutLane l : p.out().lanes) if (!l.st.refused()) dst.add(l.lane);
    }

    /**
     * Holds or releases a pipe before its first active record. A held pipe is not sendable for the scheduler or
     * reinjection; a release wakes its writers.
     */
    public void holdActive(long pipeId, HoldState state) {
        Pipe p = get(pipeId);
        if (p == null) return;
        p.holdState(state);
        if (state == HoldState.NONE && p.out() != null) wake(p);
    }

    /** The pipe's activation hold; NONE for an unknown pipe. */
    public HoldState holdState(long pipeId) {
        Pipe p = get(pipeId);
        return p == null ? HoldState.NONE : p.holdState();
    }

    /** Whether the pipe's lane 0 encoded its local transport parameters. */
    public boolean paramsSent(long pipeId) {
        Pipe p = get(pipeId);
        if (p == null || p.out() == null) return false;
        Pipe.OutLane lane = p.out().lane(0);
        return lane != null && lane.tx.tpSent();
    }

    /** Every write that carries pipe 0's parameters record was made: none of the batch they went in is still held. */
    boolean paramsWhole() {
        Pipe p = get(0);
        Pipe.OutLane lane = p == null || p.out() == null ? null : p.out().lane(0);
        return lane != null && lane.tx.tpSent() && !lane.tx.hasParked();
    }

    /** Records the admission value of the carrier that joined a pipe (opaque to zmux). */
    public void setAdmitted(long pipeId, Object v) {
        Pipe p = get(pipeId);
        if (p != null) p.admitted(v);
    }

    /** The admission value of a pipe's carrier; null without one or once the pipe is gone. */
    public Object admitted(long pipeId) {
        Pipe p = get(pipeId);
        return p == null ? null : p.admitted();
    }

    public void setCarrierConn(long pipeId, Object c) {
        Pipe p = get(pipeId);
        if (p == null) return;
        if (p.conn() != null && p.conn() != c) {
            p.carrierMinimum = -1;
            carrierReplaced.accept(pipeId);
        }
        p.conn(c);
    }

    /** The physical carrier a pipe receives on: reported loss applies to every pipe on it. */
    public void setReceiveCarrier(long pipeId, Object connection) {
        Pipe pipe = get(pipeId);
        if (pipe != null) pipe.receiveCarrier(connection);
    }

    /** The counters of the carrier a pipe sends on, whose loss is reported to the peer from this sample on; null: none. */
    public void setCarrierCounters(long pipeId, CarrierCounters counters) {
        Pipe pipe = get(pipeId);
        if (pipe == null) return;
        LossBaseline baseline = null;
        if (counters != null) {
            for (Pipe other : list) {
                if (other.lossBaseline() != null && other.lossBaseline().counters() == counters) baseline = other.lossBaseline();
            }
            if (baseline == null) baseline = new LossBaseline(counters);
            counters.request();
        }
        pipe.lossBaseline(baseline);
    }

    /** The kind of a pipe's carrier, null when undeclared or the pipe is gone. */
    public io.zmux.CarrierKind carrier(long pipeId) {
        Pipe p = get(pipeId);
        return p == null ? null : p.carrier();
    }

    /** The immutable wire fate group chosen when a pipe was reserved or joined. */
    public long fateGroup(long id) throws CoreException {
        Pipe p = get(id);
        if (p == null) throw CoreException.of(CoreException.Reason.INVALID);
        return p.mp() == null ? 0 : p.mp().fate;
    }

    /** Shuts down the write side of every outbound lane not shut yet. */
    void shutdownOut() {
        for (Pipe p : list) {
            if (p.out() == null || p.out().failed()) continue;
            for (Pipe.OutLane l : p.out().lanes) {
                if (Lanes.shut(l)) {
                    outbox.action(new Action(Action.Kind.SHUTDOWN, p.id, l.lane, Action.DIR_OUT));
                }
            }
        }
    }

    /** Closes every pipe's carriers gracefully. */
    void closeAll() {
        for (Pipe p : list) closeCarrier(p, Action.Kind.CLOSE);
    }

    void abortAll() {
        for (Pipe p : list) closeCarrier(p, Action.Kind.ABORT);
    }

    private void closeCarrier(Pipe p, Action.Kind kind) {
        if (p.requestCarrierClose()) outbox.action(new Action(kind, p.id, 0, Action.DIR_BIDI));
    }

    // ---- queries ----

    /** Whether some outbound pipe still takes a CONNECTION_CLOSE. */
    boolean hasLiveOutbound() {
        for (Pipe p : list) if (canCarryClose(p)) return true;
        return false;
    }

    /** An outbound pipe that still takes a CONNECTION_CLOSE: not failed, not shut. */
    private static boolean canCarryClose(Pipe p) {
        if (p.out() == null || p.out().failed()) return false;
        Pipe.OutLane l = p.out().lane(0);
        // A held pipe that may not write it (hook running or failed) is not waited for; a bootstrap pipe whose hook
        // runs still takes it once released, the session's only pipe being the one to carry it.
        if (!p.holdState().mayWrite(HoldState.Kind.CLOSE) && (p.id != 0 || p.holdState() == HoldState.FAILED)) return false;
        return l != null && !l.st.shut() && (p.mp() == null || (p.mp().liveOut() && !p.mp().health.retired() && !p.mp().handshaking()));
    }

    /** Whether CONNECTION_CLOSE went out on every outbound pipe that takes one. */
    boolean closeSentEverywhere() {
        for (Pipe p : list) {
            if (!canCarryClose(p)) continue;
            Pipe.OutLane l = p.out().lane(0);
            if (l != null && !l.tx.closeSent()) return false;
        }
        return true;
    }

    /** Lane zero carries the close for the whole pipe. Retain only complete writes for linger. */
    boolean expireHandoff() {
        boolean accepted = false;
        for (Pipe p : list) {
            if (p.out() == null || p.out().failed()) continue;
            var lane = p.out().lane(0);
            if (lane == null) continue;
            if (lane.tx.closeDone()) {
                accepted = true;
            } else if (lane.tx.closeSent() || canCarryClose(p)) {
                p.out().fail();
                if (p.in() != null) p.in().end();
                closeCarrier(p, Action.Kind.ABORT);
            }
        }
        return accepted;
    }

    /**
     * Whether every live outbound pipe that took CONNECTION_CLOSE has written it: a failed
     * carrier no longer counts.
     */
    boolean closeWritten() {
        for (Pipe p : list) {
            if (p.out() == null || p.out().failed()) continue;
            Pipe.OutLane l = p.out().lane(0);
            if (l != null && l.tx.closeSent() && !l.tx.closeDone()) return false;
        }
        return true;
    }

    /**
     * Whether each outbound pipe that took CONNECTION_CLOSE finished writing it and shut all
     * of its live write sides (FIN or close_notify out, not only requested).
     */
    boolean closeShut() {
        for (Pipe p : list) {
            if (p.out() == null || p.out().failed()) continue;
            Pipe.OutLane l = p.out().lane(0);
            if (l != null && l.tx.closeSent() && !closeComplete(p)) return false;
        }
        return true;
    }

    /** Only stream records still awaiting a carrier result matter to application drain. */
    boolean reliableWritePending() {
        for (Pipe p : list) {
            if (p.out() == null) continue;
            for (Pipe.OutLane lane : p.out().lanes) if (lane.tx.reliableWritePending()) return true;
        }
        return false;
    }

    /** Releases carriers whose protocol linger ended, independently of the application read drain. */
    void endLingeringPipes() {
        for (Pipe p : list) {
            Pipe.InDir in = p.in();
            // EOF and CONNECTION_CLOSE both complete the inbound wait.
            if (in != null && !in.ended() && !in.closeRead()) continue;
            if (!closeComplete(p)) continue;
            if (in != null) in.end();
            closeCarrier(p, Action.Kind.CLOSE);
        }
    }

    /** Whether this pipe has no more close bytes to write or outbound lanes to shut. */
    private static boolean closeComplete(Pipe p) {
        if (p.out() == null || p.out().failed()) return true;
        Pipe.OutLane first = Seq.first(p.out().lanes);
        boolean sentClose = first.tx.closeSent();
        if (sentClose ? !first.tx.closeDone() : canCarryClose(p)) return false;
        for (Pipe.OutLane lane : p.out().lanes) {
            if (!lane.st.refused() && (sentClose || lane.st.shut()) && !lane.tx.shutDone()) return false;
        }
        return true;
    }

    /** Whether every inbound direction ended. */
    boolean inboundEnded() {
        for (Pipe p : list) if (p.in() != null && !p.in().ended()) return false;
        return true;
    }

    /** The largest smoothed RTT over outbound pipes with a sample (single pipe). */
    OptionalLong srttMax() {
        long m = -1;
        for (Pipe p : list) {
            if (p.out() != null && p.out().snd.rtt().has() && p.out().snd.rtt().smoothed() > m) m = p.out().snd.rtt().smoothed();
        }
        return m < 0 ? OptionalLong.empty() : OptionalLong.of(m);
    }

    /** Owner-loop minimum supplied by a carrier, in ns. -1 means absent. */
    public void carrierMinimum(long id, long nanos) {
        Pipe pipe = get(id);
        if (pipe != null) pipe.carrierMinimum = nanos;
    }

    private static long ownMinimum(Pipe pipe) {
        if (pipe.carrierMinimum >= 0) return pipe.carrierMinimum;
        return pipe.mp().rtt().has() ? pipe.mp().rtt().min() : -1;
    }

    private long minimum(Pipe pipe) {
        if (pipe.out() != null || pipe.carrierMinimum >= 0) return ownMinimum(pipe);
        Attach member = pipe.mp();
        if (member.fate == 0) return -1;
        long best = -1;
        for (Pipe peer : list) {
            if (!peer.servingOut() || peer.mp().fate != member.fate
                    || peer.mp().joinerLocal != member.joinerLocal) continue;
            best = Math.max(best, ownMinimum(peer));
        }
        return best;
    }

    private static boolean available(Pipe p) {
        return p.servingIn() && Tiers.requestedStatus(p) == io.zmux.internal.wire.PipeStatus.AVAILABLE;
    }

    /** The receiving endpoint's grouping for incoming data, independently of reverse traffic. */
    long classRtt(Pipe pipe) {
        if (pipe == null || !pipe.liveIn()) return -1;
        long best = minimum(pipe);
        if (!available(pipe)) return best;
        long priority = pipe.mp().tier.recvPrio();
        for (Pipe peer : list) {
            if (peer != pipe && available(peer) && peer.mp().tier.recvPrio() == priority)
                best = Math.max(best, minimum(peer));
        }
        return best;
    }

    // Compare exact fields, so a same-tick replacement or change of request
    // cannot be masked by an unchanged maximum RTT or an equal hash.
    private long inputEpoch;

    long inputEpoch() {
        for (Pipe pipe : list) {
            if (pipe.mp() == null) continue;
            int state = (pipe.liveIn() ? 1 : 0) | (available(pipe) ? 2 : 0) | (pipe.servingOut() ? 4 : 0);
            long priority = pipe.mp().tier.recvPrio();
            if (state != pipe.observedClass || pipe.observedPriority != priority) {
                pipe.observedClass = state;
                pipe.observedPriority = priority;
                inputEpoch++;
            }
        }
        return inputEpoch;
    }

    /** Whether stream directions can spread: several working outbound pipes, or one with several lanes. */
    boolean spreadable() {
        int usable = 0;
        boolean independent = false;
        for (Pipe p : list) {
            if (p.out() != null && !p.out().failed()) {
                usable++;
                if (p.out().lanes.size() > 1) independent = true;
            }
        }
        return usable > 1 || independent;
    }
}
