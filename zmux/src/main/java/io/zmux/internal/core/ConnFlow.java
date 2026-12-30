package io.zmux.internal.core;

import io.zmux.internal.memory.SharedMemory;
import io.zmux.internal.util.Num;

/**
 * Session-level flow control: the receive window, its released
 * and held credit, the buffered count, and the send credit with the send-buffer sums. The
 * stream table supplies the buffer cap and the budget supplies pressure.
 * The callback reports a due MAX_DATA.
 */
final class ConnFlow extends io.zmux.internal.memory.MemoryBudget.SendLedger {
    private final Runnable creditDue;
    private final boolean multipath;
    private final Runnable historyRoom;
    private io.zmux.internal.buffer.ReadBuf.SendPool pool;

    io.zmux.internal.buffer.ReadBuf.SendPool pool() { return pool; }
    private final OwnerQueue<SendHistory> historyWaiters = new OwnerQueue<>();
    private Runnable roomReady;
    /** Backing capacity reserved per byte of the receive window. */
    static final long RECEIVE_COST = ReceiveLayout.CREDIT_COST;
    static final long MIN_INITIAL_WINDOW = 16L << 10;

    // receiving
    private final long initialWindow;
    private long win;
    private long adv;
    private long rel;
    private long recv;
    private long buffered;
    private long bufferCap = Long.MAX_VALUE;
    private boolean growthPaused;
    private long settled;
    private long held; // Unread positions without paid replacement, whatever the blocking condition.
    private long blockSeen = -1;
    private boolean peerBlock;
    private long pendingRelease; // Earned on consumption or discard, independent of the buffer cap.
    private boolean memoryPressure;
    private Tuner tune;

    // sending
    private long sendMax;
    private long sent;
    private long blocked;
    private long creditAt;
    /** The stream directions with unsent data. */
    private int unsentStreams;

    ConnFlow(long initialWindow, Runnable creditDue, SharedMemory.Receive budget, boolean multipath, Runnable historyRoom) {
        super(budget);
        this.creditDue = creditDue;
        this.multipath = multipath;
        this.historyRoom = historyRoom;
        this.initialWindow = initialWindow;
        win = initialWindow;
        adv = initialWindow;
    }

    static SharedMemory.Receive reserveInitial(SharedMemory budget, long desired, long bidi, long uni,
                                               boolean multipath, long recordSize, boolean offer) {
        if (budget == null) return null;
        SharedMemory.Receive receive = budget.reserveReceive(new SharedMemory.Admission(
                Math.min(desired, MIN_INITIAL_WINDOW), desired, RECEIVE_COST, ReceiveLayout.WORKING,
                ReceiveLayout.LOAN_FLOOR, bidi, uni, slotMetadata(true, false, multipath), slotMetadata(false, false, multipath),
                recordSize, sendSpace(multipath)), offer);
        if (receive == null) throw new SharedMemory.Unavailable();
        // Window growth is optional; opening a local bidirectional stream is not. Growth leaves one local
        // direction funded, and a released one returns to that reserve.
        receive.keepFree(slotMetadata(true, true, multipath) + SendBacking.PREAMBLE_CHARGE);
        return receive;
    }

    static long receiveSlots(long bidi, long uni, boolean multipath) {
        return bidi * slotMetadata(true, false, multipath) + uni * slotMetadata(false, false, multipath);
    }

    void bindCarrier(SharedMemory.Carrier carrier) { carrier.bind(budget); }

    long reservedBytes() { return budget == null ? 0 : budget.reservedBytes(); }

    long windowAllowance() {
        if (budget == null) return Long.MAX_VALUE;
        settleBeforeGrowth();
        return Math.max(win, budget.windowAllowance() - Math.max(0, rel - settled));
    }

    long fundedWindow() {
        return budget == null ? win : budget.window() - Math.max(0, rel - settled);
    }

    long pressureSequence() { return budget == null ? 0 : budget.pressureSequence(); }
    boolean underPressure() { return budget != null && budget.pressure(); }

    boolean raiseSlots(long bidi, long uni) {
        return budget == null || budget.raiseSlots(bidi, slotMetadata(true, false, multipath),
                uni, slotMetadata(false, false, multipath));
    }

    void releaseReservation() {
        if (tune != null) tune.close();
        tune = null;
        if (budget != null) budget.close();
    }

    boolean openImpossible(boolean bidi) {
        long unit = slotMetadata(bidi, true, multipath) + SendBacking.PREAMBLE_CHARGE;
        return budget != null && budget.decide(unit, unit) == SharedMemory.Decision.IMPOSSIBLE;
    }

    long reserveStreams(long n, boolean bidi, boolean local) {
        return budget == null ? n : budget.reserveStreams(n, slotMetadata(bidi, local, multipath), preambleCharge(local));
    }

    void releaseStreams(long n, boolean bidi, boolean local) {
        if (budget != null) budget.releaseStreams(n, slotMetadata(bidi, local, multipath), preambleCharge(local));
    }

    private static long preambleCharge(boolean local) { return local ? SendBacking.PREAMBLE_CHARGE : 0; }

    // One reusable history page lets each direction dispatch independently, even if every
    // other direction is waiting for credit or ACK. Payload is funded at write time.
    private static long slotMetadata(boolean bidi, boolean local, boolean multipath) {
        // A local unidirectional stream also owns a handle, direction and index.
        return ReceiveLayout.STREAM_CHARGE + (!local && bidi ? SendBacking.REPLY_METADATA : 0)
                + (multipath && (local || bidi) ? SendHistory.PAGE_CHARGE : 0);
    }

    /** What a session prepays beside its credit and stream slots. */
    static long working(boolean multipath) {
        var send = sendSpace(multipath);
        return ReceiveLayout.WORKING + send.blocks() + send.history();
    }

    static SharedMemory.SendSpace sendSpace(boolean multipath) {
        return new SharedMemory.SendSpace(SendBacking.SPACE, multipath ? SendHistory.SPACE : 0);
    }

    SendBacking newBacking(Direction direction, boolean local) {
        return new SendBacking(this, budget, direction, local);
    }

    void materialize(boolean bidi, boolean local, int delta) {
        if (budget == null) return;
        long metadata = slotMetadata(bidi, local, multipath);
        if ((local || bidi) && multipath) metadata -= SendHistory.PAGE_CHARGE;
        budget.materialize(delta * metadata);
    }

    io.zmux.internal.buffer.ReadBuf encoderBlock(int capacity) {
        return pool == null || capacity > Batch.BATCH_ARENA ? null : pool.encoderBlock(capacity, budget);
    }

    boolean reserveBatch(long bytes) { return budget == null || budget.reserveContinuing(bytes, true); }
    void releaseBatch(long bytes) { if (budget != null) budget.releaseContinuing(bytes); }

    boolean growOptional(long bytes) { return budget == null || budget.grow(bytes); }

    void waitOpen(boolean bidi, Object request, Runnable wake) {
        if (budget == null) return;
        long charge = slotMetadata(bidi, true, multipath) + SendBacking.PREAMBLE_CHARGE;
        budget.register(request, charge, charge, 0, false, wake);
    }
    void withdraw(Waiter request) { if (budget != null) request.removeMemoryWait(budget); }

    long reserveOpen(boolean bidi, Waiter request) {
        return budget == null ? 1 : budget.reserveStreams(request, 1, slotMetadata(bidi, true, multipath), SendBacking.PREAMBLE_CHARGE);
    }

    boolean reserveOptional(long bytes) { return budget == null || budget.reserveView(bytes); }

    void releaseOptional(long bytes) {
        if (budget != null) budget.releaseView(bytes);
    }

    boolean reserveHistory(long bytes) { return budget == null || budget.reserveHistory(bytes); }

    void releaseHistory(long bytes) {
        if (budget != null) budget.releaseHistory(bytes);
    }

    private void registerHistory(SendHistory history) {
        long page = SendHistory.PAGE_CHARGE;
        budget.register(history, page, page <= budget.sendSpace().history() ? 0 : page, 0, false, roomReady);
        budget.offerSendSpace(history, page, false);
    }

    void waitHistory(SendHistory history, boolean waiting) {
        if (waiting) {
            historyWaiters.add(history.roomLink);
            if (roomReady != null) registerHistory(history);
        } else {
            history.roomLink.remove();
            budget.withdraw(history);
        }
    }

    void historyFloorFreed(SendHistory history) {
        history.ready();
        historyRoom.run();
    }

    void backingRoom() {
        boolean any = false;
        while (!historyWaiters.isEmpty()) {
            SendHistory next = historyWaiters.first().value();
            if (!budget.claim(next, SendHistory.PAGE_CHARGE, SharedMemory.Receive.Use.VIEW)) break;
            next.extendPaid();
            any = true;
        }
        if (any) historyRoom.run();
    }

    void pool(io.zmux.internal.buffer.ReadBuf.SendPool pool) {
        this.pool = pool;
    }

    void onRoom(Runnable ready) {
        if (budget == null) return;
        roomReady = ready;
        budget.onRoom(ready);
        for (var link = historyWaiters.first(); link != null; ) {
            var history = link.value();
            link = link.next();
            registerHistory(history);
        }
    }

    /** min(W/4, max(W/16, 256 KiB)). */
    static long updateThreshold(long w) {
        return Num.clamp(256 << 10, (w >>> 4) + ((w & 15) == 0 ? 0 : 1),
                (w >>> 2) + ((w & 3) == 0 ? 0 : 1));
    }

    /** Whether a scope's released credit must be sent now. */
    static boolean creditDue(long c, long l, long w, long received, boolean blockedFrame) {
        if (c <= l) return false;
        long d = c - l;
        if (d >= updateThreshold(w)) return true;
        if (received >= l || blockedFrame) return true;
        return l - received < w / 4 && d >= Math.min(w / 4, 32 << 10);
    }

    // ---- receiving ----

    long window() { return win; }
    long advertised() { return adv; }
    long received() { return recv; }
    long buffered() { return buffered; }
    boolean peerBlocked() { return peerBlock; }
    Tuner tuner() { return tune; }

    /** The tuner, started once a quarter of the window was received; null before. */
    Tuner tunerIfDue(WindowTuner owner) {
        if (tune == null && recv >= win / 4) tune = Tuner.create(owner);
        return tune;
    }

    /**
     * Counts newly received session bytes; false when they exceed the advertised limit
     * (FLOW_CONTROL_ERROR).
     */
    boolean received(long n) {
        if (n > adv - recv) return false;
        recv += n;
        return true;
    }

    boolean growthPaused() { return growthPaused; }

    void bufferCap(long cap) {
        if (cap == bufferCap) return;
        bufferCap = cap;
        settle(true);
    }

    /** At most the part below the cap earns a replacement on receipt. */
    void buffer(long n) {
        if (n == 0) return;
        buffered += n;
        held += n;
        settle(false);
    }

    /**
     * Retire offset history and remove buffered bytes in one settlement. A held
     * byte consumed by this read gets its credit before another account can
     * take the backing. A discard can remove bytes before history retires.
     */
    void retire(long offsets, long consumed) {
        if (offsets == 0 && consumed == 0) return;
        if (consumed > buffered) throw new IllegalStateException("buffered bytes below zero");
        settled += offsets;
        buffered -= consumed;
        long released = Math.min(consumed, held);
        held -= released;
        pendingRelease += released;
        settle(false);
    }

    /** Releases session credit for bytes that are never buffered (discarded on arrival, a reset's gap). */
    void releaseUnbuffered(long n) {
        if (n == 0) return;
        pendingRelease += n;
        settle(false);
    }

    // Reserve the replacement BEFORE releasing an unread byte. Retirement makes
    // room reusable even at zero budget headroom. Never lower an earned limit.
    private void settle(boolean retry) {
        if (buffered >= bufferCap) growthPaused = true;
        else if (buffered < bufferCap - bufferCap / 2) growthPaused = false;
        long before = maxDataValue();
        long capRoom = Math.max(0, bufferCap - (buffered - held));
        long eligible = held == 0 || underPressure() ? 0 : Math.min(held, capRoom);
        long candidate = rel + pendingRelease + eligible;
        if (memoryPressure) win = Math.max(initialWindow, Math.max(0, before - candidate));
        if (budget != null) {
            // The account holds both the window and paid replacements for unread data.
            long paid = buffered - held;
            long keep = Math.max(win, adv - settled - paid);
            long needed = Math.max(keep + paid, before - settled);
            long wanted = Math.max(needed, candidate + win - settled);
            long granted = budget.renew(needed, wanted, capRoom, eligible);
            candidate = Math.min(candidate, settled + granted - win);
        }
        long delta = Math.max(0, candidate - rel);
        // Mandatory releases take priority over replacing unread positions.
        long earned = Math.min(delta, pendingRelease);
        pendingRelease -= earned;
        held -= delta - earned;
        rel += delta;
        if (retry && delta > 0 && proposedMaxData() > adv) {
            receiveBalances();
            creditDue.run();
        } else checkCredit();
    }

    /** Reduces the target under listener pressure while retaining all outstanding wire credit. */
    void memoryPressure(boolean active) {
        if (memoryPressure == active) return;
        memoryPressure = active;
        if (active && tune != null) tune.delivery.reset();
        settle(true);
    }

    void checkCredit() {
        receiveBalances();
        if (creditDue(proposedMaxData(), adv, win, recv, peerBlock)) creditDue.run();
    }

    void receiveCreditRoom() {
        if (pendingRelease != 0 || held != 0) settle(true);
        else checkCredit();
    }

    void settleBeforeGrowth() {
        if (pendingRelease != 0 || held != 0) settle(true);
    }

    boolean revertTrial() {
        long next = tune.delivery.revert(rel, win);
        if (next == win) return false;
        win = next;
        // Return surplus backing even with other streams unread.
        settle(false);
        return true;
    }

    /** Raises the window to w (auto-tuning or the application's predicate). */
    void grow(long w) {
        w = Math.min(w, io.zmux.internal.wire.VarInt.MAX);
        if (w <= win) return;
        if (budget != null) {
            settleBeforeGrowth();
            long overlap = Math.max(0, rel - settled);
            if (budget.growWindow(w + overlap) < w + overlap) return;
        }
        if (w <= win) return;
        win = w;
        checkCredit();
    }

    /** A DATA_BLOCKED at v (v ≤ the advertised limit, checked by the caller); true when it repeats an older one. */
    boolean onDataBlocked(long v) {
        boolean stale = v <= blockSeen;
        blockSeen = Math.max(blockSeen, v);
        if (tune != null) tune.delivery.outOfCredit(v);
        if (v == adv) {
            peerBlock = true;
            checkCredit();
        }
        return stale;
    }

    /** The MAX_DATA value to send now. */
    long maxDataValue() {
        return Math.max(adv, proposedMaxData());
    }

    private long proposedMaxData() {
        return Math.min(rel + win, io.zmux.internal.wire.VarInt.MAX);
    }

    /** Whether MAX_DATA v is worth sending (force: a copy is owed). */
    boolean maxDataWanted(long v, boolean force) {
        return v > adv || adv == 0 || force;
    }

    /** MAX_DATA v was written. */
    void maxDataSent(long v) {
        if (v <= adv) return;
        if (tune != null) tune.delivery.sent(adv, v, recv == adv);
        adv = v;
        peerBlock = false;
    }

    // ---- sending ----

    long sendMax() { return sendMax; }
    long sent() { return sent; }
    long creditAt() { return creditAt; }

    /** Unused session send credit. */
    long room() {
        return sendMax - Math.min(sendMax, sent);
    }

    /** The peer's initial limit (or an assumed one). */
    void sendLimit(long v) {
        sendMax = v;
    }

    void restartEarly() {
        if (budget != null) budget.disownSends();
        sent = 0;
        sendMax = 0;
        blocked = 0;
    }

    /** A MAX_DATA from the peer; false when it raises nothing. */
    boolean onMaxData(long v, long now) {
        if (v <= sendMax) return false;
        if (sent >= sendMax) creditAt = now;
        sendMax = v;
        return true;
    }

    void consumed(long n) {
        sent += n;
    }

    /** Marks the session blocked at its current limit; false when already marked there. */
    boolean markBlocked() {
        if (blocked == sendMax + 1) return false;
        blocked = sendMax + 1;
        return true;
    }

    /** Still blocked at the limit that was marked (DATA_BLOCKED is current). */
    boolean blockedAtLimit() {
        return blocked == sendMax + 1;
    }

    // ---- send-buffer sums ----

    void preamble(long delta) { overhead(delta, 0, 0); }
    void sentPreamble(long bytes) { overhead(-bytes, multipath ? bytes : 0, 0); }
    void acknowledged(long preamble) { overhead(0, -preamble, 0); }

    // Only roots have identity. Counts are never compared by identity. Reuse small
    // counts on the same range as boxed positive ints, including the one-slice case.
    private record GapCount(int refs) {
        private static final GapCount[] SMALL = new GapCount[128];
        static {
            for (int i = 1; i < SMALL.length; i++) SMALL[i] = new GapCount(i);
        }
        static GapCount of(int n) { return n < SMALL.length ? SMALL[n] : new GapCount(n); }
    }

    private java.util.IdentityHashMap<io.zmux.internal.buffer.ReadBuf, GapCount> gapRoots;
    void gap(io.zmux.internal.buffer.ReadBuf owner, boolean held) {
        var root = owner.root();
        if (gapRoots == null) gapRoots = new java.util.IdentityHashMap<>();
        GapCount count = gapRoots.get(root);
        int refs = count == null ? 0 : count.refs();
        if (held) {
            if (refs == 0) overhead(0, 0, root.capacity());
            gapRoots.put(root, GapCount.of(refs + 1));
        } else if (refs == 1) {
            overhead(0, 0, -root.capacity());
            gapRoots.remove(root);
            if (gapRoots.isEmpty()) gapRoots = null;
        } else gapRoots.put(root, GapCount.of(refs - 1));
    }
    long netReleasable() { return budget == null ? 0 : budget.netReleasable(); }

    private void receiveBalances() {
        if (budget != null) budget.received(buffered, Math.max(0, maxDataValue() - settled - buffered));
    }

    void flight(long bytes) { if (budget != null) budget.flight(bytes); }

    SharedMemory.Receive receiveAccount() { return budget; }

    /** Follows every change of st's unsent bytes and the end of its sending part. */
    void refresh(Stream st) {
        refresh(st.snd, st.unsent(), st.snd.queueEnd(), st.snd.wwait(), 0, st.discarded || st.snd.cancelled());
        unsentStreams += st.snd.syncUnsent();
    }

    /** {@link #refresh(Stream)} once n leased bytes left the lane for the queue. */
    void drained(Stream st, int n) {
        refresh(st.snd, st.unsent(), st.snd.queueEnd(), st.snd.wwait(), n, false);
        unsentStreams += st.snd.syncUnsent();
    }

    /** Whether the session's credit holds unsent data back. */
    boolean holdsUnsent() { return sent >= sendMax && unsentStreams != 0; }

    /** CLOSED: no buffer remains. */
    void clearBuffers() {
        buffered = 0;
        endSends();
    }
}
