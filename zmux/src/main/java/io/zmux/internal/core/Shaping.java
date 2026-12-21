package io.zmux.internal.core;

import io.zmux.internal.util.Num;
import io.zmux.internal.util.Seq;
import java.time.Duration;

import io.zmux.shaping.Capability;
import io.zmux.shaping.CoverIntent;
import io.zmux.shaping.CoverIntent.Placement;
import io.zmux.shaping.DatagramView;
import io.zmux.shaping.RuntimeReason;
import io.zmux.shaping.UnitPlan;
import java.util.EnumMap;
import io.zmux.shaping.Event;
import io.zmux.shaping.EventKind;
import io.zmux.shaping.RecordCursor;
import io.zmux.shaping.RecordPlan;
import io.zmux.shaping.RecordView;
import io.zmux.shaping.Effects;
import io.zmux.shaping.Shaper;
import io.zmux.shaping.ShaperFactory;
import io.zmux.shaping.ShapingLimits;
import io.zmux.shaping.ShapingMeters;
import io.zmux.shaping.ShapingStats;
import io.zmux.shaping.ShapingBudget;
import io.zmux.shaping.UnitClass;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Record shaping: a {@link Shaper} per outbound pipe proposes record sizes and timing; this
 * class executes the proposals within the protocol's limits and the configured bounds.
 * The hot path skips this state when neither policy nor accounting has been installed. Owner thread only.
 */
final class Shaping {
    /** What shaping needs of the session. */
    interface Port {
        long now();
        /** The peer's max_record_size, at most 65535. */
        int peerRecordLimit();
        int preambleLimit();
        /** Whether the peer is a zmux endpoint. */
        boolean peerZmux();
        boolean standaloneRoom(int earlier);
        void markStandalone();
        /** Stream data waits to be scheduled. */
        boolean dataWaiting();
        boolean coverEligible(Pipe p);
        /**
         * When a shaping delay of p's next record ends because the record carries a pending PIPE_ACK: the
         * acknowledgement's deadline, zmux_max_ack_delay after the first ack-eliciting byte it
         * reports. The peer's PTO and so its T_suspect count on that bound; held longer, the
         * peer's working pipe turns suspect at every exchange. {@link Time#NEVER} when p carries none.
         */
        long ackRelease(Pipe p);
    }

    /** Drivers arm no gate timer earlier than this. */
    static final long GRANULARITY = Time.MILLISECOND;

    private final Port port;
    private final PipeTable pipes;
    private final Accounts accounts;
    /** Effective policy and host restrictions. Delay is measured in nanoseconds. */
    private boolean noPadding, noPause, noInjection;
    private long maxDelay;
    private final long origin;
    private ShapingBudget budget;
    private ShapingLimits limits;
    private record JoinHold(long start, long due, long generation, java.util.function.BooleanSupplier live,
                            Runnable release) {}
    private java.util.LinkedHashMap<Object, JoinHold> handshakeHolds;
    private ShaperFactory factory;
    private java.util.function.Consumer<Event> observation;
    /** Bumped by setShaper: a pipe's instance of an older generation is replaced. */
    private long gen;
    private long turn;
    private java.util.ArrayDeque<CoverFeedback> feedback;
    private record CoverFeedback(PipeShape shape, Event event) {}
    // Counters.
    private long stallSpent, maxAddedDelay, injectionChanges, acceptedBytes, sentBytes, clamped, faults, reasonChanges;
    private final InjectionTally injection = new InjectionTally();
    private EnumMap<RuntimeReason, Long> reasons;
    /**
     * accounts: the session's, on the clock of origin in microseconds. The budget is installed there when this
     * shaping is published; a candidate that is not leaves them as they are.
     */
    Shaping(Port port, PipeTable pipes, Accounts accounts, ShapingBudget budget, ShapingLimits limits, long origin) {
        this.port = port;
        this.pipes = pipes;
        this.origin = origin;
        this.accounts = accounts;
        policy(budget, limits);
    }

    /** The session publishes this shaping: its budget takes effect in the accounts. */
    void published() {
        if (accounts.budget() != budget) accounts.install(budget, limits);
    }

    private void take(ShapingBudget b, ShapingLimits l) {
        policy(b, l);
        accounts.install(b, l);
    }

    /** b null: shaping is disabled, and nothing is added to any unit. */
    private void policy(ShapingBudget b, ShapingLimits l) {
        budget = b;
        limits = l;
        noPadding = b == null || !l.padding();
        noPause = b == null || !l.pause();
        noInjection = b == null || !l.injection() || !b.injection();
        maxDelay = b == null ? 0 : Time.nanos(l.maxAddedDelay(b));
    }

    ShapingBudget budget() { return budget; }

    /** Whether shaping is disabled: every account is frozen, and units go as they would unshaped. */
    boolean disabled() { return budget == null; }

    /** Replaces limits after validation and tightens outstanding holds in place. */
    void limits(ShapingBudget nextBudget, ShapingLimits nextLimits) {
        long changedAt = port.now();
        for (Pipe p : pipes.all()) {
            PipeShape ps = p.shape();
            if (ps == null || !ps.active()) continue;
            ps.settleHeld();
            if (ps.recordDelayLane != null) ps.advanceRecordDelay(changedAt);
            if (ps.nativeHold != null) ps.nativeHold.advance(changedAt, ps.nativeReady);
        }
        take(nextBudget, nextLimits);
        if (handshakeHolds != null && !handshakeHolds.isEmpty()) handshakeHolds.replaceAll((key, h) -> {
            long updated = Math.max(changedAt, Time.add(h.start, noPause ? 0 : maxDelay));
            // A policy change can shorten a hold, even after its original deadline.
            return new JoinHold(h.start, Math.min(h.due, updated), h.generation, h.live, h.release);
        });
        for (Pipe p : pipes.all()) {
            PipeShape ps = p.shape();
            if (ps == null || !ps.active()) continue;
            if (noPadding || noInjection) ps.withdrawParkedCover();
            if (noPause) {
                ps.hold = Long.MIN_VALUE;
                ps.rateAsked = 0;
                ps.bucket.rate(0);
            } else if (ps.rateAsked != 0) {
                ps.setRate();
            }
            long now = port.now();
            if (ps.recordDelayLane != null) {
                ps.recordReady = Math.min(ps.recordReady, Time.add(now,
                        boundedDelay(Long.MAX_VALUE, ps.recordDelayLane.shapeDelay.spent)));
            }
            if (ps.nativeItem != null) {
                ps.nativeReady = Math.min(ps.nativeReady, Time.add(now,
                        boundedDelay(Long.MAX_VALUE, ps.nativeItem.delay.spent)));
            }
        }
        pipes.wakeWriters();
    }

    /** The scope of p's outbound attachment, which starts at its first planned unit; null without one. */
    Accounts.Scope scope(Pipe p) {
        if (p == null || p.out() == null) return null;
        return p.out().failed() ? p.accounts() : scope(p.wireObservation());
    }

    Accounts.Scope scope(OutputObservation output) {
        if (output == null) return null;
        if (output.accounts() == null) output.accounts(accounts.attach());
        return output.accounts();
    }

    /** The chains a unit of class c pays under: those of the charge its plan names, else of the class's default. */
    Accounts.Chains chains(io.zmux.shaping.Charge named, UnitClass c) { return accounts.chains(named, c); }

    /** What chains admit for a unit of pipe now, live reservations counted. */
    long room(Pipe pipe, Accounts.Chains chains) { return accounts.room(scope(pipe), chains); }

    /** Why chains cannot pay want for a unit of pipe; null when they can. */
    RuntimeReason shortfall(Pipe pipe, Accounts.Chains chains, long want) { return accounts.shortfall(scope(pipe), chains, want); }

    /** The session's accounts. */
    Accounts accounts() { return accounts; }

    /** Opens a payment for units of pipe: it carries their increments and the ordinary bytes of their dispatch. */
    long open(Pipe pipe) { return accounts.open(scope(pipe)); }

    /**
     * Reserves the increment of one unit of pipe into payment, whole or not at all, under key, its place in the
     * dispatch; clipped: the accompanying padding its charge did not admit. The layout was chosen within what the
     * chains admit in this turn, so a shortfall is a broken invariant.
     */
    void admit(long payment, Accounts.Chains chains, long extra, int key, long clipped) {
        if (accounts.admit(payment, chains, extra, true, key, clipped) != extra) {
            throw new IllegalStateException("layout exceeds shaping allowance");
        }
    }

    /** Reserves and commits the padding of the native datagram that pipe's shaper planned last; the payment of the datagram. */
    long submit(long extra, Pipe pipe) {
        PipeShape ps = pipe.shape();
        long payment = open(pipe);
        try {
            admit(payment, ps == null || ps.nativeChains == null ? chains(null, UnitClass.DATAGRAM) : ps.nativeChains, extra, 0,
                    ps == null ? 0 : ps.nativeClipped);
        } catch (IllegalStateException invalid) {
            accounts.release(payment);
            throw invalid;
        }
        if (ps != null) ps.nativeClipped = 0;
        accounts.commit(payment);
        return payment;
    }

    /** The releases and credits a shaper of pipe asked for take effect, in execution order. */
    private void transfer(Pipe pipe, Effects effects) {
        var transfers = effects.transfers();
        if (transfers.isEmpty()) return;
        Accounts.Scope scope = scope(pipe);
        for (var t : transfers) {
            switch (t.kind()) {
                case RELEASE -> accounts.release(scope, t.account(), t.bytes(), t.forMicros());
                case CREDIT -> accounts.credit(scope, t.account(), t.bytes(), false);
                case CREDIT_TO -> accounts.credit(scope, t.account(), t.bytes(), true);
            }
        }
    }

    java.util.Map<String, io.zmux.shaping.AccountStats> pipeAccounts(Pipe pipe, boolean local) {
        Accounts.Scope scope = pipe.accounts();
        return scope == null ? java.util.Map.of() : accounts.stats(scope, local);
    }

    long pipeClipped(Pipe pipe) {
        Accounts.Scope scope = pipe.accounts();
        return scope == null ? 0 : accounts.clippedBytes(scope);
    }

    /** The session clock relative to its origin, in microseconds; negative before it. */
    private long us(long t) { return Math.floorDiv(Time.sub(t, origin), 1000); }

    /** A decision was reduced to a limit. */
    void clamp() { clip(RuntimeReason.CLIPPED_ROOM); }

    void clip(RuntimeReason reason) {
        clamped = BalanceMeter.addSat(clamped, 1);
        reason(reason);
    }

    void reason(RuntimeReason reason) {
        if (reasons == null) reasons = new EnumMap<>(RuntimeReason.class);
        reasons.merge(reason, 1L, BalanceMeter::addSat);
        reasonChanges++;
    }

    /** Projects the account at the session clock without changing its balance. */
    ShapingMeters meters() { return meters(maxAddedDelay); }

    ShapingMeters snapshotMeters() { return meters(maxConsumedDelay()); }

    private ShapingMeters meters(long delay) { return meters(delay, null); }

    private ShapingMeters meters(long delay, OutputObservation output) {
        return meters(delay, output, null);
    }

    private ShapingMeters meters(long delay, OutputObservation output, ShapingMeters.Accounts reader) {
        return new ShapingMeters(-1L, stallSpent / 1000, accounts.earned(),
                accounts.exact() ? ShapingStats.Precision.EXACT : ShapingStats.Precision.UNAVAILABLE, Duration.ofNanos(delay), gen,
                output == null ? 0 : output.proved(), output == null ? owner -> 0 : output.snapshotWindows(),
                reader == null ? ShapingMeters.ZERO.accounts() : reader);
    }

    long signature() {
        return accounts.revision() + acceptedBytes + sentBytes + injectionChanges + clamped + stallSpent
                + faults + recordSplits + recordSplitRejectedOverheadLimit + maxAddedDelay + port.now() / Time.SECOND + reasonChanges;
    }

    private long recordSplits, recordSplitRejectedOverheadLimit;

    ShapingStats stats(long handshakeFaults, long handshakeUnplanned) {
        return new ShapingStats(Duration.ofNanos(stallSpent), Duration.ofNanos(maxConsumedDelay()), accounts.earned(),
                accounts.exact() ? ShapingStats.Precision.EXACT : ShapingStats.Precision.UNAVAILABLE,
                accounts.stats(false), accounts.stats(true), accounts.clippedBytes(),
                acceptedBytes, sentBytes, injection.snapshot(), reasons == null ? java.util.Map.of() : reasons, clamped,
                BalanceMeter.addSat(faults, handshakeFaults), handshakeUnplanned,
                recordSplits, recordSplitRejectedOverheadLimit);
    }

    private long maxConsumedDelay() {
        long now = port.now();
        long max = maxAddedDelay;
        if (handshakeHolds != null) for (JoinHold hold : handshakeHolds.values()) max = Math.max(max, Math.max(0, Math.min(now, releaseAt(hold)) - hold.start));
        for (Pipe p : pipes.all()) {
            PipeShape ps = p.shape();
            if (ps == null) continue;
            if (ps.heldSince != Time.NEVER) max = Math.max(max, elapsedHold(ps.gateLane.shapeDelay, ps.heldSince, ps.gateCheck, now));
            if (ps.recordDatagrams != null) max = Math.max(max, ps.recordDatagrams.projected(now, ps.recordDeadline()));
            else if (ps.recordDelayLane != null && !ps.recordDelayLane.tx.notWritable())
                max = Math.max(max, elapsedHold(ps.recordDelayLane.shapeDelay, ps.recordStart, ps.recordDeadline(), now));
            if (ps.nativeHold != null) max = Math.max(max, ps.nativeHold.projected(now, ps.nativeReady()));
        }
        return max;
    }

    /** Per-unit wait history carried through layout changes and policy replacement. */
    static final class Delay {
        private long spent, start, end;

        long additional(long from, long until) {
            long overlap = Math.max(0, Math.min(until, end) - Math.max(from, start));
            return Math.max(0, until - from - overlap);
        }

        /** The deliberate hold already spent; queue delay measures exclude it. */
        long spent() { return spent; }

        void reset() { spent = start = end = 0; }
    }

    private void accountWait(Delay delay, long from, long until) {
        if (until <= from) return;
        long added = delay.additional(from, until);
        if (delay.spent != 0 && from <= delay.end && until >= delay.start) {
            delay.start = Math.min(delay.start, from);
            delay.end = Math.max(delay.end, until);
        } else {
            delay.start = from;
            delay.end = until;
        }
        delay.spent = Time.add(delay.spent, added);
        maxAddedDelay = Math.max(maxAddedDelay, delay.spent);
        addStall(added);
    }

    private static long elapsedHold(Delay delay, long start, long release, long now) {
        return Time.add(delay.spent, delay.additional(start, Math.min(now, release)));
    }

    /** A single gate accounts for its selected datagram and any ordinarily eligible followers. */
    final class DatagramHold {
        private Datagrams.NativeWork head;
        private Datagrams.SendFlow flow;
        private java.util.function.Predicate<Datagrams.NativeWork> eligible;
        private long since, due;
        private boolean closed;

        DatagramHold(Datagrams.NativeWork head, Datagrams.SendFlow flow,
                     java.util.function.Predicate<Datagrams.NativeWork> eligible, long since, long due) {
            this.head = head;
            this.flow = flow;
            this.eligible = eligible;
            this.since = since;
            this.due = due;
            if (flow != null) {
                if (flow.hold() != null) flow.hold().close();
                flow.hold(this);
            }
        }

        private boolean eligible(Datagrams.NativeWork item) {
            return eligible == null || eligible.test(item);
        }

        private long release(Datagrams.NativeWork item, long t) {
            if (!eligible(item)) return t;
            return Math.min(t, Math.min(item.expiry(),
                    Time.add(Math.max(since, item.eligibleSince()), Math.max(0, maxDelay - item.delay.spent))));
        }

        long deadline(long limit) {
            long t = Math.min(due, limit);
            if (closed || !eligible(head)) return t;
            t = release(head, t);
            if (flow != null) for (Datagrams.Out out : flow.queue) {
                if (out != head) t = release(out, t);
            }
            return t;
        }

        long projected(long now, long limit) {
            if (closed || !eligible(head)) return 0;
            long t = deadline(limit);
            long max = elapsedHold(head.delay, Math.max(since, head.eligibleSince()), t, now);
            if (flow != null) for (Datagrams.Out out : flow.queue) {
                if (out != head && eligible(out)) max = Math.max(max,
                        elapsedHold(out.delay, Math.max(since, out.eligibleSince()), t, now));
            }
            return max;
        }

        void advance(long now) { advance(now, Time.NEVER); }

        void advance(long now, long limit) {
            if (closed) return;
            due = deadline(limit);
            long end = Math.min(now, due);
            if (eligible(head)) {
                accountWait(head.delay, Math.max(since, head.eligibleSince()), end);
                if (flow != null) for (Datagrams.Out out : flow.queue) {
                    if (out != head && eligible(out)) accountWait(out.delay, Math.max(since, out.eligibleSince()), end);
                }
            }
            since = now;
        }

        void close() { close(Time.NEVER); }

        void close(long limit) {
            if (closed) return;
            advance(port.now(), limit);
            closed = true;
            if (flow != null && flow.hold() == this) flow.hold(null);
            head = null;
            flow = null;
            eligible = null;
        }
    }

    /**
     * Admits what a carrier brings to a new attachment as one unit: every message and the offered record keep within the
     * delay bound and the local limits, and are paid in full by the accounts that paid them first, each after those
     * before it. Null when one is not, and then nothing is held and no reading shows the attachment.
     */
    HandshakeAdmission admitHandshake(HandshakeReceipts receipts, OfferReceipt offer, long observedNanoTime) {
        var messages = receipts.messages();
        long[] dispatched = new long[messages.size() + 1];
        for (int i = 0; i < messages.size(); i++) {
            var message = messages.get(i);
            if (forbids(message.extraBytes(), message.delayNanos())) return null;
            dispatched[i] = us(Time.sub(port.now(), Math.max(0, observedNanoTime - message.dispatchNanoTime())));
        }
        if (forbids(offer.extra(), offer.delay())) return null;
        dispatched[messages.size()] = offer.dispatchedAt() == Time.NEVER ? us(port.now()) : us(offer.dispatchedAt());
        Accounts.Scope scope = accounts.prepareAttachment();
        long[] payments = accounts.redeem(scope, receipts, offer);
        if (payments == null) {
            scope.end();
            return null;
        }
        return new HandshakeAdmission(this, offer, receipts, scope, payments, dispatched);
    }

    private boolean forbids(int extra, long delay) {
        return delay > maxDelay || (noPause && delay != 0) || (noPadding && extra != 0);
    }

    /**
     * The attachment that output observes takes the admitted payments over: the ordinary bytes go to their dispatch
     * bins, and each part to its account.
     */
    void transferHandshake(HandshakeAdmission admitted, OutputObservation output) {
        if (output.accounts() != admitted.scope()) throw new IllegalStateException("handshake admitted for another attachment");
        admitted.scope().publish();
        var messages = admitted.receipts().messages();
        for (int i = 0; i < messages.size(); i++) {
            var message = messages.get(i);
            settle(output, admitted.payments()[i], admitted.dispatched()[i], message.ordinaryBytes(), message.extraBytes(), message.delayNanos());
        }
        var offer = admitted.offer();
        settle(output, admitted.payments()[messages.size()], admitted.dispatched()[messages.size()], offer.ordinary(), offer.extra(), offer.delay());
    }

    private void settle(OutputObservation output, long payment, long dispatchedUs, long ordinary, long extra, long delay) {
        accounts.commit(payment);
        accounts.dispatchedAt(payment, dispatchedUs);
        accounts.settle(payment, ordinary, extra, false);
        output.handshake(BalanceMeter.addSat(ordinary, extra));
        addStall(delay);
        maxAddedDelay = Math.max(maxAddedDelay, delay);
    }

    /** The reservations of an admission return, newest first; accounts that nothing opened but it leave no reading. */
    void cancelHandshake(HandshakeAdmission admitted) {
        long[] payments = admitted.payments();
        for (int i = payments.length - 1; i >= 0; i--) accounts.release(payments[i]);
        admitted.scope().end();
    }

    /** What the charge of this name, or the default of handshake messages, admits for a message of output's attachment. */
    long handshakeRoom(OutputObservation output, String charge) {
        return disabled() ? 0 : accounts.room(scope(output), accounts.chains(charge, UnitClass.HANDSHAKE));
    }

    /**
     * Reserves bytes of optional padding of a Join message for output's attachment, whole, under the charge of this
     * name or the default of handshake messages. The message was laid out within that charge's room in this turn.
     */
    long reserveHandshake(OutputObservation output, String charge, int bytes) {
        long payment = accounts.open(scope(output));
        if (accounts.admit(payment, accounts.chains(charge, UnitClass.HANDSHAKE), bytes, true, 0, 0) != bytes) {
            accounts.release(payment);
            throw new IllegalStateException("handshake layout exceeds shaping allowance");
        }
        return payment;
    }

    /** A Join message that will not be submitted gives its reservation back. */
    void dropHandshake(HandshakePlans.Padding padding) {
        if (accounts.uncommitted(padding.payment())) accounts.release(padding.payment());
    }

    /** A submitted Join message: its optional bytes are one span, paid like any other increment. */
    final class HandshakeWrite {
        private final int size;
        private final HandshakePlans.Padding padding;
        private final boolean atomic;
        private final long payment;
        private final OutputObservation.Dispatch output;
        private int prefix, covered;
        private boolean closed;

        HandshakeWrite(int size, HandshakePlans.Padding padding, boolean atomic, OutputObservation observation) {
            if (padding.offset() > size - padding.length()) throw new IllegalArgumentException("invalid handshake layout");
            this.size = size;
            this.padding = padding;
            this.atomic = atomic;
            // The readings of an attachment's accounts start with the first message it sends.
            var scope = scope(observation);
            if (scope != null) scope.publish();
            // The encoder reserved the padding as it laid the message out; a message without any carries its ordinary bytes.
            payment = padding.payment() != Accounts.NONE ? padding.payment() : accounts.open(scope);
            if (accounts.amount(payment) != padding.length()) throw new IllegalStateException("handshake padding is not reserved");
            accounts.commit(payment);
            output = observation == null ? null : observation.submit(size);
        }

        void report(int confirmed, boolean terminal, boolean unknown) {
            if (closed) return;
            if (confirmed < 0 || confirmed > size || (atomic && confirmed != 0 && confirmed < size)) {
                unknown = true;
                confirmed = prefix;
            }
            int proved = Math.max(prefix, confirmed);
            int extra = Num.clamp(proved - padding.offset(), 0, padding.length());
            int delta = extra - covered;
            int base = proved - prefix - delta;
            if (output != null) output.progress(base + delta, terminal);
            prefix = proved;
            covered = extra;
            if (terminal) {
                accounts.settle(payment, base, delta, unknown);
                closed = true;
            } else {
                accounts.progress(payment, base, delta);
            }
        }
    }

    HandshakeWrite submitHandshake(int size, HandshakePlans.Padding padding, boolean atomic, OutputObservation output) {
        return new HandshakeWrite(size, padding, atomic, output);
    }

    long generation() { return gen; }

    void holdJoin(Object key, long wait, java.util.function.BooleanSupplier live, Runnable release) {
        if (handshakeHolds == null) handshakeHolds = new java.util.LinkedHashMap<>();
        handshakeHolds.put(key, new JoinHold(port.now(), Time.add(port.now(), wait), gen, live, release));
    }

    void cancelJoinHold(Object key) {
        if (handshakeHolds == null || handshakeHolds.isEmpty()) return;
        JoinHold hold = handshakeHolds.remove(key);
        if (hold != null) settleJoinHold(hold, port.now());
    }

    private void settleJoinHold(JoinHold hold, long now) {
        long elapsed = Math.max(0, Math.min(now, releaseAt(hold)) - hold.start);
        maxAddedDelay = Math.max(maxAddedDelay, elapsed);
        addStall(elapsed);
    }

    private long releaseAt(JoinHold hold) {
        return hold.generation == gen && !noPause
                ? hold.due : Math.min(hold.due, port.now());
    }

    private void releaseJoins(long now) {
        if (handshakeHolds == null || handshakeHolds.isEmpty()) return;
        for (Object key : java.util.List.copyOf(handshakeHolds.keySet())) {
            JoinHold hold = handshakeHolds.get(key);
            if (hold == null || releaseAt(hold) > now) continue;
            handshakeHolds.remove(key);
            settleJoinHold(hold, now);
            if (hold.live.getAsBoolean()) hold.release.run();
        }
    }

    boolean noPadding() { return noPadding; }
    boolean peerZmux() { return port.peerZmux(); }

    private void validate(io.zmux.shaping.GateRequirement gates, Duration bound) {
        if (!gates.fits(bound.toNanos() / 1000, port.preambleLimit())) {
            throw new IllegalArgumentException("conflict: rate/burst recovery exceeds max_added_delay");
        }
    }

    void validateLimits(ShapingLimits next) {
        if (budget == null) return;
        Duration bounds = next.maxAddedDelay(budget);
        if (factory != null) validate(factory.gateRequirement(), bounds);
        for (Pipe p : pipes.all()) {
            PipeShape ps = p.shape();
            if (ps != null && ps.active()) validate(ps.sh.gateRequirement(), bounds);
        }
    }

    private static Shaper create(ShaperFactory f, Pipe p) {
        return f == null ? null : f.create(new io.zmux.shaping.ShapedPipe(io.zmux.PipeId.of(p.id),
                p.carrier(), writeOverhead(p), p.variant()));
    }

    /** x is installed under candidate: it resolves its names there, before its capabilities are read. */
    private PipeShape prepare(Pipe p, Shaper x, long generation, ShapingBudget candidate, ShapingLimits bounds) {
        PipeShape ps = new PipeShape(p, x, generation);
        if (x != null) {
            validate(x.gateRequirement(), bounds.maxAddedDelay(candidate));
            x.install(accounts.names(candidate));
            Set<Capability> caps = Set.copyOf(x.capabilities());
            ps.plan = caps.contains(Capability.PLAN);
            ps.datagram = caps.contains(Capability.DATAGRAM_PLAN);
            ps.outbound = caps.contains(Capability.OUTBOUND);
            ps.includeControl = caps.contains(Capability.INCLUDE_CONTROL);
            ps.streams = caps.contains(Capability.STREAMS);
            ps.budget = caps.contains(Capability.BUDGET);
        }
        return ps;
    }

    /** candidate null disables shaping, and then f is null. */
    void setFactory(ShaperFactory f, ShapingBudget candidate, ShapingLimits bounds, Runnable publish) {
        if (candidate == null && f != null) throw new IllegalArgumentException("a disabled direction has no shaper");
        if (f != null) {
            validate(f.gateRequirement(), bounds.maxAddedDelay(candidate));
            // Whatever pipes exist now, a name the candidate lacks refuses the whole installation.
            f.install(accounts.names(candidate));
        }
        var prepared = new java.util.ArrayList<PipeShape>();
        for (Pipe p : pipes.all()) {
            if (f != null && available(p)) prepared.add(prepare(p, create(f, p), gen + 1, candidate, bounds));
        }
        publish.run();
        factory = f;
        gen++;
        for (Pipe p : pipes.all()) {
            retire(p);
            p.shape(null);
            p.wireObservation().resetWindows();
        }
        limits(candidate, bounds);
        for (PipeShape ps : prepared) activate(ps);
        pipes.wakeWriters();
    }

    boolean setPipe(long id, Shaper x, Runnable publish) {
        Pipe p = pipes.get(id);
        if (p == null || p.out() == null) return false;
        if (budget == null && x != null) throw new IllegalStateException("shaping is disabled");
        PipeShape ps = prepare(p, x, gen, budget, limits);
        publish.run();
        retire(p);
        p.wireObservation().resetWindows();
        activate(ps);
        pipes.wakeWriters(id);
        return true;
    }

    private static boolean available(Pipe p) {
        return p.out() != null && !p.out().failed() && (p.mp() == null || !p.mp().handshaking());
    }

    PipeShape of(Pipe p) {
        if (!available(p)) return null;
        PipeShape ps = p.shape();
        if (ps == null || ps.gen != gen) {
            if (factory == null) return null;
            try {
                ps = prepare(p, create(factory, p), gen, budget, limits);
            } catch (RuntimeException | AssertionError invalid) {
                faults++;
                ps = new PipeShape(p, null, gen);
            }
            activate(ps);
        }
        return ps.active() ? ps : null;
    }

    /** The write overhead of p's outbound carrier (lane 0). */
    private static int writeOverhead(Pipe p) {
        var out = p.out();
        return out == null || out.lanes.isEmpty() ? 0 : Seq.first(out.lanes).st.info().overhead(true);
    }

    private static void retire(Pipe p) {
        PipeShape old = p.shape();
        if (old != null && old.active()) {
            old.event(EventKind.REPLACED, 0);
            old.cancelNative(RuntimeReason.STALE_GENERATION);
            old.reset();
        }
    }

    private static void activate(PipeShape ps) {
        ps.output = ps.p.wireObservation();
        ps.p.shape(ps);
        if (ps.active()) ps.event(EventKind.START, 0);
    }

    private long boundedDelay(long asked) { return boundedDelay(asked, 0); }

    private long boundedDelay(long asked, long prior) {
        if (noPause) return 0;
        return Num.clamp(asked, 0, Math.max(0, maxDelay - prior));
    }

    /** Bounds a pause and meters the granted wait. */
    long pause(long asked) { return pause(asked, 0); }

    private long pause(long asked, long prior) {
        long delay = boundedDelay(asked, prior);
        if (delay < asked) clip(noPause ? RuntimeReason.DISABLED : RuntimeReason.OVERHEAD_LIMIT);
        return delay;
    }

    private void addStall(long d) { stallSpent = d > Long.MAX_VALUE - stallSpent ? Long.MAX_VALUE : stallSpent + d; }

    /**
     * H_p, the record hold of failure detection: the longest a record of p without urgent frames may be held between building and
     * handing to the carrier, as bounded now; 0 unshaped by plans, or when nothing bounds one wait.
     */
    long maxHold(Pipe p) {
        PipeShape ps = p.shape();
        if (ps == null || ps.sh == null || !ps.plan || noPause) return 0;
        return boundedDelay(maxDelay);
    }

    /** Whether the pipe's gate holds stream data now. */
    static boolean held(Pipe p, Pipe.OutLane lane, long now) {
        PipeShape ps = p.shape();
        return ps != null && ps.active() && ps.held(lane, now);
    }

    /** The planned record of p waits for its delay: nothing goes out on the pipe but closing frames. */
    static boolean delaying(Pipe p, long now) {
        PipeShape ps = p.shape();
        return ps != null && ps.sh != null && ps.delaying(now);
    }

    /** A due standalone or opportunistic request can wake the reliable writer. */
    boolean wants(Pipe p, long lane) {
        PipeShape ps = p.shape();
        return lane == 0 && ps != null && ps.standaloneDue() && port.coverEligible(p);
    }

    void inject(RecordWriter w) {
        PipeShape ps = w.shape();
        if (ps != null && wants(ps.p, w.b().lane()) && w.canStandaloneCover()) w.cover();
    }

    CoverAdmission admit(PipeShape ps, CoverIntent request, int capacity, java.util.function.IntUnaryOperator cost,
                         long candidate, boolean limited, int earlier) {
        var chains = chains(request.charge(), UnitClass.COVER);
        return CoverAdmission.decide(request, capacity, 1, cost, ps.output.proved(request.owner(), request.window()),
                ps.output.pending(request.owner(), request.window()), candidate, room(ps.p, chains),
                want -> shortfall(ps.p, chains, want), noInjection || noPadding, limited && !port.standaloneRoom(earlier));
    }

    void commit(RecordWriter w) {
        if (w.b().bytes() != 0) w.b().payment(this, w.pipe());
        for (var result : w.coverResults()) if (result.rejection() != null) reportCover(result);
    }

    /** Reserves the cost of an admitted cover request under its charge, in a payment of its own until its record is committed. */
    long reserveCover(RecordWriter.CoverResult result, Pipe pipe) {
        long payment = open(pipe);
        try {
            admit(payment, chains(result.request().charge(), UnitClass.COVER), result.cost(), 0, 0);
        } catch (IllegalStateException invalid) {
            accounts.release(payment);
            throw invalid;
        }
        return payment;
    }

    /**
     * A parked cover request is admitted again against the current state of its accounts, its own reservation
     * excluded; the payment that holds what is admitted now.
     */
    long readmitCover(long held, RecordWriter.CoverResult result, Pipe pipe) {
        accounts.release(held);
        long payment = open(pipe);
        accounts.admit(payment, chains(result.request().charge(), UnitClass.COVER), result.cost(), true, 0, 0);
        return payment;
    }

    void finishCover(RecordWriter.CoverResult result, RuntimeReason rejection) {
        if (rejection == null) reportCover(result);
        else reportCover(new RecordWriter.CoverResult(result.shape(), result.request(), 0, 0,
                result.standalone(), rejection));
    }

    private void reportCover(RecordWriter.CoverResult result) {
        PipeShape ps = result.shape();
        RuntimeReason rejection = result.rejection();
        // Both tallies see every adjudication, even when the attachment later retires.
        ps.p.recordInjection(rejection);
        injection.record(rejection);
        injectionChanges++;
        EventKind kind;
        if (rejection == null) {
            if (result.standalone() && !port.peerZmux()) port.markStandalone();
            acceptedBytes = BalanceMeter.addSat(acceptedBytes, result.bytes());
            kind = EventKind.INJECTION_ACCEPTED;
        } else {
            if (rejection != RuntimeReason.TARGET_MET) reason(rejection);
            kind = EventKind.INJECTION_REJECTED;
        }
        Event event = ps.snapshot(kind, 0, result.bytes(), 0, null, false, false,
                result.request().id(), result.cost(), result.rejection(), result.request().owner());
        if (feedback == null) feedback = new java.util.ArrayDeque<>();
        feedback.addLast(new CoverFeedback(ps, event));
        if (observation != null) ps.observe(event);
    }

    boolean feedbackPending() {
        if (feedback != null && !feedback.isEmpty()) return true;
        for (Pipe p : pipes.all()) {
            PipeShape ps = p.shape();
            if (ps == null || !port.coverEligible(p)) continue;
            var lane = p.out().lane(0);
            if (lane != null && lane.tx.hasParked() && lane.tx.hasParkedCover(ps::targetMet)) return true;
            if (!ps.due()) continue;
            if (ps.measuredTargetDue() || (ps.startTurn == turn && ps.requestsStandalone())) return true;
        }
        return false;
    }

    void beginTurn() {
        turn++;
        int ready = feedback == null ? 0 : feedback.size();
        for (int i = 0; i < ready; i++) {
            var entry = feedback.removeFirst();
            if (entry.shape().current()) entry.shape().deliverFeedback(entry.event());
        }
        for (Pipe p : pipes.all()) {
            PipeShape ps = p.shape();
            if (ps == null || !ps.active()) continue;
            ps.resolveMeasuredTarget();
            if (ps.due() && ps.startTurn == turn - 1 && ps.standaloneDue()) pipes.wakeWriters(p.id);
        }
    }

    void observe(java.util.function.Consumer<Event> observer) { observation = observer; }

    void coverSent(int bytes) { sentBytes = BalanceMeter.addSat(sentBytes, bytes); }

    void completeCover(PipeShape origin, long lane, long id, int bytes, RuntimeReason result) {
        if (result != null) reason(result);
        if (origin.active() && origin.p.shape() == origin && pipes.get(origin.p.id) == origin.p) {
            origin.deliver(EventKind.INJECTION_CARRIER_COMPLETED, lane, bytes, 0, Event.Unit.RECORD, false, false, id, 0, result);
        } else if (observation != null) observation.accept(new Event(EventKind.INJECTION_CARRIER_COMPLETED, origin.pid,
                lane, port.now(), bytes, 0, meters(), Event.Unit.RECORD, false, false, id, 0, result));
    }

    void outbound(PipeShape ps, long lane, int length, Event.Unit unit, boolean data, boolean control) {
        if (ps == null || !ps.wantsOutbound() || (!data && !(control && ps.includeControl))
                || !ps.current()) return;
        ps.deliver(EventKind.OUTBOUND, lane, length, 0, unit, data, control, 0, 0, null);
    }

    long parkedDeadline(Pipe pipe, Pipe.OutLane lane) {
        var tx = lane.tx;
        return Math.min(port.ackRelease(pipe), Math.min(tx.parkedReadyAt(), Time.add(tx.parkedSince(), boundedDelay(Long.MAX_VALUE, lane.shapeDelay.spent))));
    }

    void accountParkedWait(Pipe pipe, Pipe.OutLane lane, long now) {
        accountWait(lane.shapeDelay, lane.tx.parkedSince(), Math.min(now, parkedDeadline(pipe, lane)));
    }

    void finishParkedWait(Pipe pipe, Pipe.OutLane lane, long now) {
        accountParkedWait(pipe, lane, now);
        lane.shapeDelay.reset();
    }

    /** The earliest shaping timer. */
    long deadline() {
        long t = Time.NEVER;
        if (handshakeHolds != null) for (JoinHold hold : handshakeHolds.values()) t = Math.min(t, releaseAt(hold));
        boolean waiting = port.dataWaiting();
        for (Pipe p : pipes.all()) {
            if (p.out() != null) for (var lane : p.out().lanes) {
                if (!lane.tx.hasParked() || lane.tx.writing() || lane.tx.notWritable()) continue;
                long ready = parkedDeadline(p, lane);
                if (lane.tx.parkedWakePending()) t = Math.min(t, ready);
            }
            PipeShape ps = p.shape();
            if (ps == null || ps.sh == null) continue;
            t = Math.min(t, ps.wakeAt);
            if (ps.nativeWake) t = Math.min(t, ps.nativeReady());
            t = Math.min(t, ps.coverWake);
            if (ps.recordWake) t = Math.min(t, ps.recordDeadline());
            if (ps.wake && waiting) {
                t = Math.min(t, ps.gateCheck);
            }
        }
        return t;
    }

    private static long unsignedMin(long a, long b) { return Long.compareUnsigned(a, b) < 0 ? a : b; }

    /** Runs the due shaping timers. */
    void timeout(long now) {
        releaseJoins(now);
        for (Pipe p : pipes.all()) {
            if (p.out() != null) for (var lane : p.out().lanes) {
                if (lane.tx.parkedWakePending() && lane.tx.hasParked() && !lane.tx.writing() && !lane.tx.notWritable()
                        && now >= parkedDeadline(p, lane)) {
                    lane.tx.clearParkedWake();
                    pipes.wakeWriters(p.id);
                }
            }
            PipeShape ps = p.shape();
            if (ps == null || ps.sh == null) continue;
            long at = ps.wakeAt;
            if (ps.nativeWake && ps.nativeReady() <= now) {
                ps.nativeWake = false;
                pipes.wakeWriters(p.id);
            }
            if (at <= now) {
                ps.wakeAt = Time.NEVER;
                ps.event(EventKind.TIMER, 0);
                if (!ps.active()) continue;
            }
            if (ps.coverWake <= now) {
                ps.coverWake = Time.NEVER;
                ps.resolveMeasuredTarget();
                if (ps.standaloneDue()) pipes.wakeWriters(p.id);
            }
            if (ps.recordWake && ps.recordDeadline() <= now) {
                ps.recordWake = false;
                pipes.wakeWriters(p.id);
            }
            if (ps.wake && ps.gateCheck <= now && !ps.held(ps.gateLane, now)) {
                ps.wake = false;
                pipes.wakeWriters(p.id);
            }
        }
    }

    /** Ends shaping of a pipe whose outbound direction failed. */
    static void pipeDown(Pipe p) {
        if (p.accounts() != null) p.accounts().end();
        PipeShape ps = p.shape();
        if (ps != null && ps.sh != null) {
            ps.event(EventKind.PIPE_FAILED, 0);
            ps.reset();
        }
    }

    void endStreamCover(long id) {
        for (Pipe p : pipes.all()) {
            PipeShape ps = p.shape();
            if (ps != null && ps.firstFrameFor(id)) ps.reject(RuntimeReason.CLIPPED_ROOM);
        }
    }

    /** Reports a stream event to the pipes that asked for it. */
    void stream(EventKind k, long id) { stream(k, id, true); }

    /** Reports a stream event. The peer's unidirectional streams have no local first frame. */
    void stream(EventKind k, long id, boolean cover) {
        if (k == EventKind.STREAM_END) endStreamCover(id);
        for (Pipe p : pipes.all()) {
            PipeShape ps = of(p);
            if (ps != null && ps.streams) {
                ps.deliver(ps.snapshot(k, 0, 0, id, null, false, false, 0, 0, null, 0, !cover));
            }
        }
    }

    void firstFrame(RecordWriter writer, long id, int record) {
        for (Pipe p : pipes.all()) {
            PipeShape ps = p.shape();
            if (ps == null || !ps.firstFrameFor(id)) continue;
            if (p != writer.pipe() || writer.b().lane() != 0 || !port.coverEligible(p) || !ps.due()) {
                ps.reject(RuntimeReason.CLIPPED_ROOM);
            } else {
                ps.firstWriter = writer;
                ps.firstRecord = record;
            }
        }
    }

    static int framesFor(int n, boolean sizeField, int over, int padTo, int padMultiple, int pad) {
        int l = WireLength.wireOf(n, sizeField, over);
        int t = UnitPlan.target(l, padTo, padMultiple, pad);
        return t <= l ? n : Math.max(WireLength.framesOf(t, sizeField, over), n);
    }

    /** The shaping state of one outbound pipe. */
    final class PipeShape {
        final Pipe p;
        /** The pipe ID the shaper sees, made once. */
        final io.zmux.PipeId pid;
        private Shaper sh;
        final long gen;
        private boolean plan, datagram, outbound, includeControl, streams, budget;
        private long seq;
        /** The plan applies to the next record. */
        private boolean planned;
        private RecordPlan rp = new RecordPlan();

        RecordPlan recordPlan() { return rp; }
        private RecordCursor cursor;
        private int acceptedBeforeEvent, validSamples;
        private final Effects effects = new Effects();
        private final UnitPlan nativePlan = new UnitPlan();
        private Datagrams.NativeWork nativeItem;
        private Datagrams direction;
        private DatagramHold nativeHold, recordDatagrams;
        private Datagrams.ChannelUse nativeChannel;
        private long nativeReservation;
        /** The chains of the native datagram planned last, and the padding its charge did not admit at its release. */
        private Accounts.Chains nativeChains;
        private long nativeClipped;
        /** Open calls during which the account readings of this pipe's meters may be taken. */
        private int reading;
        private final ShapingMeters.Accounts reader = new ShapingMeters.Accounts() {
            @Override public long left(io.zmux.shaping.AccountRef account) { return accounts.left(readable(), account); }
            @Override public long consumed(io.zmux.shaping.AccountRef account) { return accounts.consumed(readable(), account); }
            @Override public long earned(io.zmux.shaping.AccountRef account) { return accounts.earned(readable(), account); }
        };

        /** The scope the readings are taken in, while a call that delivered them runs on the owner. */
        private Accounts.Scope readable() {
            if (reading == 0) throw new IllegalStateException("account readings are valid only during the call that delivered them");
            return scope(p);
        }
        private long nativeReady;
        private boolean nativeWake, recordWake;
        private long recordStart, recordReady;
        private Pipe.OutLane recordDelayLane;
        /** How the plan's lengths read in frames bytes: the size field, the write overhead, the largest frames length. */
        private boolean sizeField;
        private int over;
        /** Stream data waits until then. */
        private long hold = Long.MIN_VALUE;
        /** The latest end of a pause asked for: an answer repeats it, and a limit may have shortened that pause. */
        private Pipe.OutLane gateLane;
        /** The plan's padTo as asked, on the carrier. */
        private int wirePadTo;
        /** The rate as answered; the bucket holds the rate in force. */
        private long rateAsked;
        private final TokenBucket bucket = new TokenBucket();
        /** The rate gate holds data since then; NEVER: not held. */
        private long heldSince = Time.NEVER;
        /** A writer waits for hold or tokens. */
        private boolean wake;
        /** The minimum check time for the current wait. */
        private long gateCheck;
        private OutputObservation output;
        private CoverIntent intent;
        private long startTurn = -1;
        private long coverWake = Time.NEVER;
        private RecordWriter firstWriter;
        private int firstRecord;
        private long wakeAt = Time.NEVER;
        /** The pipe's weight in scheduler views; 0: none. */
        private long weight;

        PipeShape(Pipe p, Shaper sh, long gen) { this.p = p; this.sh = sh; this.gen = gen; pid = io.zmux.PipeId.of(p.id); }

        Shaping owner() { return Shaping.this; }

        /** The observer sees an adjudication as it is made, its readings with it. */
        private void observe(Event event) {
            reading++;
            try {
                observation.accept(event);
            } finally {
                reading--;
            }
        }

        /** The plan applies to the record being built. */
        boolean planned() { return planned; }

        /** An instance is installed. */
        boolean active() { return sh != null; }

        /** The weight in scheduler views; 0: none. */
        long weight() { return weight; }

        /** Drops the instance and every pending item. */
        void reset() {
            withdrawParkedCover();
            settleHeld();
            cancelNative(RuntimeReason.CANCELLED);
            finishRecordDelay();
            finishSamples(0);
            sh = null;
            planned = false;
            hold = Long.MIN_VALUE;
            rateAsked = 0;
            bucket.rate(0);
            bucket.burst(0);
            heldSince = Time.NEVER;
            wake = false;
            clearInjection();
            wakeAt = Time.NEVER;
            weight = 0;
        }

        private void fault() {
            faults++;
            reset();
        }

        void stop(boolean notify) {
            if (sh == null) return;
            if (notify) event(EventKind.STOPPED, 0);
            reset();
        }

        void event(EventKind kind, long stream) {
            deliver(kind, 0, 0, stream, null, false, false, 0, 0, null);
        }

        boolean current() { return active() && p.shape() == this && pipes.get(p.id) == p; }

        ShapingMeters pipeMeters() { return meters(maxAddedDelay, output, reader); }

        Event snapshot(EventKind kind, long lane, int length, long stream, Event.Unit unit, boolean data,
                       boolean control, long id, int cost, RuntimeReason reason, int requestOwner) {
            return snapshot(kind, lane, length, stream, unit, data, control, id, cost, reason, requestOwner, false);
        }

        Event snapshot(EventKind kind, long lane, int length, long stream, Event.Unit unit, boolean data,
                       boolean control, long id, int cost, RuntimeReason reason, int requestOwner, boolean peerUni) {
            return new Event(kind, pid, lane, port.now(), length, stream, budget ? pipeMeters() : ShapingMeters.ZERO,
                    unit, data, control, id, cost, reason, kind == EventKind.STREAM_OPEN || kind == EventKind.STREAM_END,
                    peerUni, requestOwner);
        }

        void deliver(EventKind kind, long lane, int length, long stream, Event.Unit unit, boolean data,
                     boolean control, long id, int cost, RuntimeReason rejection) {
            deliver(snapshot(kind, lane, length, stream, unit, data, control, id, cost, rejection, 0));
        }

        private void deliverFeedback(Event event) {
            deliver(new Event(event.kind(), pid, 0, event.nowNanos(), event.length(), 0,
                    budget ? pipeMeters() : ShapingMeters.ZERO, null, false, false, event.requestId(),
                    event.wireCost(), event.reason(), false, false, event.requestOwner()), false);
        }

        private void deliver(Event event) { deliver(event, true); }

        private void deliver(Event event, boolean observe) {
            Shaper x = sh;
            if (x == null) return;
            effects.clear();
            reading++;
            try {
                if (observe && observation != null) observation.accept(event);
                if (event.kind() == EventKind.REPLACED || event.kind() == EventKind.PIPE_FAILED)
                    finishSamples(0);
                else beforeEvent();
                x.onEvent(event, effects);
            } catch (RuntimeException | AssertionError failed) {
                fault();
                return;
            } finally {
                reading--;
            }
            if (event.kind().mayInject()) apply(effects, event);
        }

        CoverIntent intent() { return intent; }
        boolean due() { return intent != null && intent.notBeforeNanos() <= port.now(); }

        boolean hasDueWork() {
            return intent.target() || requestsStandalone();
        }

        boolean requestsStandalone() {
            return intent.placement() == Placement.STANDALONE || intent.placement() == Placement.MERGE_OPPORTUNISTIC;
        }

        boolean standaloneDue() { return due() && startTurn != turn && requestsStandalone(); }

        private boolean standaloneFallback;

        void deferCoverToStandalone() {
            standaloneFallback = true;
            pipes.wakeWriters(p.id);
        }

        boolean firstFrameFor(long id) {
            return intent != null && intent.placement() == Placement.MERGE_STREAM_FIRST_FRAME
                    && intent.streamId() != null && intent.streamId() == id;
        }

        boolean mergeTarget(RecordWriter writer, int record) {
            if (!due() || !port.coverEligible(p) || writer.b().lane() != 0) return false;
            return switch (intent.placement()) {
                case STANDALONE -> false;
                case MERGE_OPPORTUNISTIC -> !standaloneFallback;
                case MERGE_NEXT -> true;
                case MERGE_STREAM_FIRST_FRAME -> firstWriter == writer && firstRecord == record;
            };
        }

        boolean firstLayout(RecordWriter writer, int record) { return firstWriter == writer && firstRecord == record; }

        boolean measuredTargetDue() {
            return due() && targetMet(intent);
        }

        boolean targetMet(CoverIntent request) {
            return request.target() && Long.compareUnsigned(output.proved(request.owner(), request.window()), request.amount()) >= 0;
        }

        void resolveMeasuredTarget() {
            withdrawParkedCover(this::targetMet, RuntimeReason.TARGET_MET);
            if (measuredTargetDue() && port.coverEligible(p)) {
                reject(admit(this, intent, 0, i -> 0, 0, false, 0).reason());
            }
        }

        void clearInjection() {
            intent = null;
            standaloneFallback = false;
            firstWriter = null;
            startTurn = -1;
            coverWake = Time.NEVER;
        }

        void reject(RuntimeReason reason) {
            CoverIntent request = intent;
            clearInjection();
            reportCover(new RecordWriter.CoverResult(this, request, 0, 0, false, reason));
        }

        boolean wantsOutbound() { return active() && outbound; }
        boolean serialNative() { return active() && (datagram || outbound); }

        private void withdrawParkedCover() {
            withdrawParkedCover(any -> true, RuntimeReason.CANCELLED);
        }

        private void withdrawParkedCover(Predicate<CoverIntent> selected, RuntimeReason reason) {
            var lane = p.out() == null ? null : p.out().lane(0);
            if (lane != null && lane.tx.hasParked()) lane.tx.withdrawParkedCover(lane.st.info().framing(), selected, reason);
        }

        void cancelIntents() {
            withdrawParkedCover();
            cancelNative(RuntimeReason.CANCELLED);
            clearInjection();
            wakeAt = Time.NEVER;
        }

        void apply(Effects e, Event origin) {
            if (e.isEmpty()) return;
            transfer(p, e);
            if (e.isStopRequested()) {
                stop(true);
                return;
            }
            long now = port.now();
            for (var reset : e.windowResets()) {
                withdrawParkedCover(request -> request.target() && request.owner() == reset.owner(), RuntimeReason.CANCELLED);
                if (intent != null && intent.target() && intent.owner() == reset.owner()) reject(RuntimeReason.CANCELLED);
                output.reset(reset.owner(), reset.window());
            }
            CoverIntent next = e.isInjectNone() ? null : e.coverIntent();
            boolean peerUniFirst = origin != null && origin.peerUnidirectional() && next != null
                    && next.placement() == Placement.MERGE_STREAM_FIRST_FRAME;
            if (e.isInjectSet() && !peerUniFirst) {
                withdrawParkedCover(any -> true, RuntimeReason.CLIPPED_ROOM);
                if (intent != null) reject(RuntimeReason.CLIPPED_ROOM);
                if (next != null) {
                    if (next.id() != 0) {
                        if (next.placement() != Placement.MERGE_STREAM_FIRST_FRAME) {
                            intent = next;
                        } else if (origin == null || origin.kind() != EventKind.STREAM_OPEN || !origin.hasStream()
                                || next.streamId() == null || next.streamId() != origin.stream()) {
                            intent = next;
                            reject(RuntimeReason.CLIPPED_ROOM);
                        } else {
                            intent = next;
                        }
                        if (intent != null) {
                            if (origin != null && origin.kind() == EventKind.START) startTurn = turn;
                            if (hasDueWork() && !due()) coverWake = intent.notBeforeNanos();
                        }
                    }
                }
            }
            if (e.isGateSet() && !noPause) {
                hold = Math.max(hold, e.gatePauseUntilNanos());
                // Both are unsigned: what lies above a bound takes the bound.
                long r = unsignedMin(e.gateRate(), io.zmux.shaping.Account.MAX_RATE);
                long b = TokenBucket.burstFloor(e.gateBurst(), port.peerRecordLimit());
                if (r != rateAsked || b != bucket.burst()) {
                    if (r != 0 && e.gateBurst() != 0 && Long.compareUnsigned(e.gateBurst(), RecordPlan.MIN_MAX_LENGTH) < 0) clamped++;
                    settleHeld();
                    rateAsked = r;
                    bucket.burst(b);
                    setRate();
                    bucket.reset(us(now));
                }
            }
            if (e.isWakeSet()) {
                wakeAt = e.isWakeNone() ? Time.NEVER : e.wakeAtNanos();

            }
            if (e.isWeightSet() && e.weight() >= 0) weight = e.weight();
            pipes.wakeWriters(p.id);
        }

        /** Counts the time the rate gate has held data so far; the gate changes now. */
        private void settleHeld() {
            if (heldSince != Time.NEVER && gateLane != null) accountWait(gateLane.shapeDelay, heldSince, Math.min(port.now(), gateCheck));
            heldSince = Time.NEVER;
            wake = false;
        }

        private void setRate() {
            if (rateAsked != bucket.rate()) {
                bucket.fill(us(port.now()));
                settleHeld();
                bucket.rate(rateAsked);
            }
        }

        /** The planned record waits for its delay: it has not passed, and the record carries no PIPE_ACK whose deadline has. */
        boolean delaying(long now) {
            return planned && recordDelayLane != null && now < recordDeadline();
        }

        long recordDeadline() {
            long limit = Math.min(recordReady, port.ackRelease(p));
            return recordDatagrams == null ? limit : recordDatagrams.deadline(limit);
        }

        boolean held(Pipe.OutLane lane, long now) {
            if (gateLane != lane) settleHeld();
            gateLane = lane;
            if (lane.tx.notWritable() || lane.tx.writing()) {
                settleHeld();
                return false;
            }
            if (bucket.rate() > 0) bucket.fill(us(now));
            long release = hold;
            if (bucket.rate() > 0 && bucket.held()) {
                long at = bucket.release();
                release = Math.max(release, at < 0 ? Time.NEVER : Time.mul(at, Time.MICROSECOND));
            }
            if (release <= now || noPause) {
                settleHeld();
                return false;
            }
            if (heldSince == Time.NEVER) heldSince = now;
            gateCheck = Math.min(release, Time.add(heldSince, boundedDelay(Long.MAX_VALUE, gateLane.shapeDelay.spent)));
            wake = now < gateCheck;
            if (!wake) settleHeld();
            return wake;
        }

        int dataFit(RecordWriter w, int room) {
            if (room <= 0) return room;
            Pipe.OutLane lane = writerLane(w);
            if (held(lane, port.now())) return 0;
            if (bucket.rate() == 0 || lane.shapeDelay.spent >= maxDelay) return room;
            return Num.clamp(bucket.tokens(), 0, room);
        }

        void spent(long n) {
            if (bucket.rate() <= 0) return;
            // Once the deadline opens the gate, exempt bytes cannot create debt for the next unit.
            if (gateLane != null && gateLane.shapeDelay.spent >= maxDelay) n = Num.clamp(bucket.tokens(), 0, n);
            bucket.take(n);
        }

        /** Plans the record the writer opens next; false when the instance ended. */
        boolean prep(RecordWriter w) {
            if (sh == null) return false;
            if (!planned) {
                acceptedBeforeEvent = 0;
                rp = sample(w, 0, writeStart(w));
                if (!active()) return false;
                install(w, rp);
                if (!active()) return false;
                if (rp.delayNanos() > 0) {
                    long now = port.now();
                    Pipe.OutLane lane = writerLane(w);
                    long prior = lane.shapeDelay.spent;
                    if (heldSince != Time.NEVER && gateLane == lane) {
                        prior += lane.shapeDelay.additional(heldSince, Math.min(now, gateCheck));
                    }
                    long wait = pause(rp.delayNanos(), prior);
                    if (wait > 0) {
                        recordDelayLane = lane;
                        recordStart = now;
                        recordReady = Time.add(now, wait);
                        recordWake = true;
                    }
                }
            }
            // A record planned in the middle of a write may open at the start of a later one, or the reverse.
            else if (over != overHere(w)) fit(w, false);
            if (delaying(port.now())) w.holdRecord();
            return true;
        }

        RecordPlan sample(RecordWriter w, int index, boolean start) {
            if (!plan || sh == null) return new RecordPlan();
            reading++;
            try {
                if (cursor == null) {
                    cursor = java.util.Objects.requireNonNull(sh.beginRecords());
                    validSamples = 0;
                }
                var result = java.util.Objects.requireNonNull(cursor.sample(new RecordView(pid, w.b().lane(), seq + index,
                        w.recMax(), start, port.now(), budget ? pipeMeters() : ShapingMeters.ZERO)));
                validSamples++;
                return result;
            } catch (RuntimeException | AssertionError e) {
                fault();
                return new RecordPlan();
            } finally {
                reading--;
            }
        }

        void finishSamples(int accepted) {
            var current = cursor;
            cursor = null;
            if (current == null) return;
            try {
                current.finish(Num.clamp(accepted - acceptedBeforeEvent, 0, validSamples));
            } catch (RuntimeException | AssertionError e) {
                fault();
            }
        }

        // A timer, stream notification or native send can intervene while the mandatory first plan waits.
        // Publish that prefix before delivering the event. A suffix then samples the updated machine.
        private void beforeEvent() {
            if (cursor != null && planned) {
                finishSamples(1);
                acceptedBeforeEvent = 1;
            }
        }

        void install(RecordWriter w, RecordPlan next) {
            planned = true;
            rp = next;
            wirePadTo = rp.padTo();
            fit(w, true);
            int r = WireLength.wireOf(w.recMax(), sizeField, over);
            if (rp.padMultiple() > r) { rp.padMultiple(r); clamp(); }
            if (rp.pad() > r) { rp.pad(r); clamp(); }
            if (rp.isStop()) {
                transfer(p, rp.effects());
                clearInjection();
            } else apply(rp.effects(), null);
        }

        int maxFrames(int recordOverhead) { return maxFrames(rp, recordOverhead); }

        int maxFrames(RecordPlan next, int overhead) {
            if (next.maxLength() <= 0) return Integer.MAX_VALUE;
            int frames = WireLength.framesOf(next.maxLength(), sizeField, overhead);
            if (WireLength.wireOf(frames, sizeField, overhead) > next.maxLength()) frames--;
            return Math.max(RecordPlan.MIN_MAX_LENGTH, frames);
        }

        long readyAfter(long wait) { return Time.add(port.now(), wait); }

        long suffixWait(RecordWriter w, RecordPlan next) {
            return boundedDelay(next.delayNanos(), writerLane(w).shapeDelay.spent);
        }

        void countBoundaries(int boundaries, boolean accepted) {
            if (accepted) recordSplits = BalanceMeter.addSat(recordSplits, boundaries);
            else recordSplitRejectedOverheadLimit = BalanceMeter.addSat(recordSplitRejectedOverheadLimit, boundaries);
            p.recordSplits(boundaries, accepted);
        }

        /** The write overhead of a record w opens now. */
        int overHere(RecordWriter w) { return laneInfo(w).overhead(w.writeStart()); }

        CarrierInfo carrierInfo(RecordWriter w) { return laneInfo(w); }

        long framingBytes(RecordWriter w) {
            if (w.recs() == 0) return 0;
            CarrierInfo info = laneInfo(w);
            return (long) info.overhead(true) + (long) (w.recs() - 1) * info.overhead(false)
                    + (long) w.b().priorWriteStarts(w.recs()) * info.writeOverhead();
        }

        private boolean writeStart(RecordWriter w) {
            return w.writeStart() || laneInfo(w).writesEachRecord();
        }

        private Pipe.OutLane writerLane(RecordWriter w) {
            var lane = p.out().lane(w.b().lane());
            assert lane != null : "the writer has an outbound lane";
            return lane;
        }

        private CarrierInfo laneInfo(RecordWriter w) {
            return writerLane(w).st.info();
        }

        void refit(RecordWriter w) { fit(w, false); }

        /** Reads the plan's lengths for a record w opens now; count: its clamps are counted, once for a record. */
        private void fit(RecordWriter w, boolean count) {
            sizeField = w.framing() == Framing.BYTES;
            over = overHere(w);
            int padTo = wirePadTo;
            // No padding target goes beyond a record, so that the targets cannot overflow.
            int r = WireLength.wireOf(w.recMax(), sizeField, over);
            if (padTo > r) {
                padTo = r;
                if (count) clamp();
            }
            rp.padTo(padTo);
        }

        /** The frames bytes the plan gives a record of n frames bytes. */
        int target(int n) {
            return framesFor(n, sizeField, over, rp.padTo(), rp.padMultiple(), rp.pad());
        }

        Datagrams.NativeWork nativeItem() { return nativeItem; }
        long nativeReady() { return nativeHold == null ? nativeReady : nativeHold.deadline(nativeReady); }

        void nativeRoom(Datagrams.ChannelUse next) {
            if (nativeChannel.equals(next)) return;
            nativeHold.advance(port.now(), nativeReady);
            nativeChannel = next;
        }

        void clearNative() {
            if (nativeItem == null) return;
            nativeHold.close(nativeReady);
            nativeHold = null;
            nativeChannel = null;
            direction = null;
            if (nativeItem instanceof Datagrams.Out out) out.releaseReservation(this);
            if (nativeReservation != Accounts.NONE) {
                accounts.release(nativeReservation);
                nativeReservation = Accounts.NONE;
            }
            nativeItem = null;
            nativeReady = 0;
            nativeWake = false;
            pipes.wakeWriters(p.id);
        }

        void cancelNative(RuntimeReason why) {
            if (nativeItem == null) return;
            reason(why);
            clearNative();
        }

        int nativePadding(Datagrams dg, Datagrams.ChannelUse channel, Datagrams.NativeWork item,
                          Datagrams.SendFlow flow, boolean replica, long deadline) {
            if (!active() || !datagram) return 0;
            long now = port.now();
            int base = io.zmux.internal.wire.ChannelDatagram.length(channel.id(), item.dataLengthAt(dg));
            int room = Math.max(base, channel.paddedLimit());
            boolean padding = channel.padding() && !noPadding;
            if (nativeItem == item) {
                if (now < nativeReady()) return -1;
                clearNative();
            } else {
                if (flow != null && flow.hold() != null) flow.hold().close();
                nativePlan.clear();
                effects.clear();
                reading++;
                try {
                    beforeEvent();
                    sh.planDatagram(new DatagramView(pid, now, base, channel.limit(), channel.room(), padding, replica,
                            budget ? pipeMeters() : ShapingMeters.ZERO), nativePlan, effects);
                } catch (RuntimeException | AssertionError failed) {
                    fault();
                    return 0;
                } finally {
                    reading--;
                }
                apply(effects, null);
                if (!active()) return 0;
                long requested = nativePlan.delayNanos();
                long beforeExpiry = Math.min(requested, Time.sub(deadline, now));
                if (beforeExpiry < requested) clip(RuntimeReason.POLICY_DEADLINE);
                long wait = pause(beforeExpiry, item.delay.spent);
                if (wait > 0) {
                    nativeItem = item;
                    direction = dg;
                    nativeChannel = channel;
                    if (padding) {
                        int target = UnitPlan.target(base, nativePlan.padTo(), nativePlan.padMultiple(), nativePlan.pad());
                        long extra = Math.min(nativeRoom(), Math.min(room, target) - base);
                        if (extra > 0) {
                            nativeReservation = open(p);
                            admit(nativeReservation, nativeChains, extra, 0, 0);
                        }
                    }
                    nativeReady = Time.add(now, wait);
                    nativeHold = new DatagramHold(item, flow, candidate ->
                            (!(candidate instanceof Datagrams.Out out) || out.ready())
                                    && nativeChannel.takes(candidate.dataLengthAt(direction)), now, nativeReady);
                    nativeWake = true;
                    return -1;
                }
            }
            int target = UnitPlan.target(base, nativePlan.padTo(), nativePlan.padMultiple(), nativePlan.pad());
            nativeClipped = 0;
            int extra = padding ? (int) Math.min(room - base, nativeRoom()) : 0;
            if (target - base > extra) {
                var reason = !channel.padding() ? RuntimeReason.UNSUPPORTED_CAPABILITY
                        : noPadding ? RuntimeReason.DISABLED
                        : extra < room - base ? RuntimeReason.OVERHEAD_LIMIT : RuntimeReason.CLIPPED_ROOM;
                clip(reason);
                // The structural limit and the channel's room cut first; the charge sees what is left.
                if (padding) nativeClipped = (long) Math.min(target, room) - base - extra;
            }
            return Math.min(target - base, extra);
        }

        /** What the charge of the planned native datagram admits. */
        private long nativeRoom() {
            nativeChains = chains(nativePlan.charge(), UnitClass.DATAGRAM);
            return room(p, nativeChains);
        }

        void recordDatagram(RecordWriter writer, Datagrams.NativeWork item, Datagrams.SendFlow flow,
                            java.util.function.Predicate<Datagrams.NativeWork> eligible) {
            if (!active()) return;
            if (flow != null && flow.hold() != null && flow.hold() != recordDatagrams) flow.hold().close();
            if (!prep(writer) || recordDelayLane == null || recordDatagrams != null) return;
            recordDatagrams = new DatagramHold(item, flow, eligible, recordStart, recordReady);
        }

        void recordDatagramSent(Datagrams.NativeWork item) {
            if (recordDatagrams != null && recordDatagrams.head == item) recordDatagrams.close(recordDeadline());
        }

        private void advanceRecordDelay(long now) {
            if (recordDatagrams != null) recordDatagrams.advance(now, recordDeadline());
            else if (!recordDelayLane.tx.notWritable()) {
                accountWait(recordDelayLane.shapeDelay, recordStart, Math.min(recordDeadline(), now));
            }
            recordStart = now;
        }

        void writableChanged(Pipe.OutLane lane, long now) {
            if (gateLane == lane) settleHeld();
            if (recordDelayLane == lane) advanceRecordDelay(now);
        }

        void finishRecordDelay() {
            if (recordDatagrams != null) {
                recordDatagrams.close(recordDeadline());
                recordDatagrams = null;
            } else if (recordDelayLane != null) advanceRecordDelay(port.now());
            recordDelayLane = null;
            recordStart = recordReady = 0;
            recordWake = false;
        }

        /** The record was closed with the plan applied. */
        void ended(RecordWriter w) {
            finishSamples(1);
            planned = false;
            finishRecordDelay();
            if (heldSince == Time.NEVER && !port.dataWaiting()) writerLane(w).shapeDelay.reset();
            seq++;
            if (rp.isStop()) w.stopAfterCommit(this);
        }
    }
}
