package io.zmux.internal.memory;

/**
 * A memory budget shared by several sessions (a listener's); the core only
 * charges and reads it. Implementations are thread-safe: the sessions run on different loops.
 */
public interface SharedMemory {
    /** The gauges of a snapshot, read from the session's components when it is taken. */
    record Gauges(io.zmux.SessionMemory memory, long streamsActive, long sendBuffered, long recvBuffered, long retained, long pipesActive,
                         long smoothedRtt, long minRtt, long latestRtt, long meanDeviation) {}

    long UNLIMITED = Long.MAX_VALUE;
    /** Bytes, {@link SharedMemory#UNLIMITED} = unlimited. */
    long limit();

    MemoryBudget ledger();

    long used();

    /** When the budget is full, with hysteresis below three quarters. */
    boolean pressure();

    /** Commits an optional physical allocation if there is headroom. */
    boolean tryCharge(long capacity);

    /** The configured minimum receive credit and mandatory stream slot are reserved atomically. */
    final class Unavailable extends IllegalStateException {
        public Unavailable() { super("session memory budget exhausted"); }
    }

    /** Physical prices and requested batches. The selected plan is computed under the grant lock. */
    record Admission(long minimum, long wanted, long cost, long working, long loanFloor,
                     long bidi, long uni, long bidiCost, long uniCost, long recordSize, SendSpace send) {
        /** Funded connection window and initial stream slots. */
        public record Grant(long window, long bidi, long uni, long slots) {
            public long logical(long recordSize) {
                return Math.addExact(window, Math.addExact(4 * recordSize,
                        Math.addExact(Math.multiplyExact(512, bidi), Math.multiplyExact(256, uni))));
            }
        }

        private static long scale(long k, long count, long n) {
            if (count == 0 || k == n) return count;
            if (k <= Long.MAX_VALUE / count) return 1 + (k * count - 1) / n;
            return java.math.BigInteger.valueOf(k).multiply(java.math.BigInteger.valueOf(count))
                    .subtract(java.math.BigInteger.ONE).divide(java.math.BigInteger.valueOf(n)).longValue() + 1;
        }

        public Grant fit(long room) {
            long working = this.working + send.blocks + send.history;
            if (room < working || (room - working) / cost < minimum) return null;
            long available = room - working - minimum * cost;
            long n = Math.max(bidi, uni);
            long low = n == 0 ? 0 : 1, high = n;
            Grant best = null;
            while (low <= high) {
                long k = best == null && high == n ? n : low + (high - low) / 2;
                long b = scale(k, bidi, n), u = scale(k, uni, n);
                if (b > available / bidiCost || u > (available - b * bidiCost) / uniCost) {
                    high = k - 1;
                } else {
                    long slots = b * bidiCost + u * uniCost;
                    best = new Grant(Math.min(wanted, (room - working - slots) / cost), b, u, slots);
                    low = k + 1;
                }
            }
            return best;
        }
    }

    /**
     * Funds the receive grant of a session, or null. An offer is one made before the carrier is known to start a
     * session: it takes a bounded share of the free bytes until {@link Receive#identified}.
     */
    Receive reserveReceive(Admission plan, boolean offer);

    /**
     * What a session prepays so that its streams can send without budget room: send blocks and scoreboard pages.
     * Every direction draws on it, for bytes within the credit of its stream only. They can leave, so it always returns.
     */
    record SendSpace(long blocks, long history) {
        public static final SendSpace NONE = new SendSpace(0, 0);
    }

    /** The result of quoting the whole request and its independently funded minimum. */
    enum Decision { ENDED, GRANTABLE, DIVISIBLE, TEMPORARY, IMPOSSIBLE }

    /** A window reservation shared with the physical holdings it backs. */
    interface Receive extends io.zmux.internal.buffer.ReceiveLoans.Budget, io.zmux.internal.buffer.ReadBuf.Account {
        @Override MemoryBudget domain();
        io.zmux.internal.loop.BufferPool.Domain cache();
        long window();
        Admission.Grant initial();
        /** The carrier of an offer starts a session: the grant is an ordinary one from now on. */
        void identified();
        boolean raiseSlots(long bidi, long bidiCost, long uni, long uniCost);
        /** The current reservation plus the receive positions eligible for optional growth. */
        long windowAllowance();
        /** Grant the complete optional step under the grant lock, or keep the current credit. */
        long growWindow(long wanted);
        /** Withdraw the notification for an optional increase that is no longer current. */
        void cancelWindowGrowth();
        /**
         * Settle earned credit, protecting already advertised offsets. The cap room excludes
         * already paid positions. Only funded replacements from the eligible suffix reduce it.
         */
        long renew(long floor, long wanted, long capRoom, long eligible);
        /** Budget room that optional window growth leaves to the owner's required admissions (a stream open). */
        void keepFree(long bytes);
        default long reserveStreams(long wanted, long metadata, long preamble) {
            return reserveStreams(null, wanted, metadata, preamble);
        }
        /** A stream opened here prepays its preamble; a peer's stream has none (0). */
        long reserveStreams(Object request, long wanted, long metadata, long preamble);
        /** Holds a prepaid preamble through its last pin, even after the account closes. */
        void claimPreamble(long bytes);
        void returnPreamble(long bytes);
        /** Notifies the registered owner when it can retry a denied commitment. */
        void onRoom(Runnable ready);
        /** The account's actual held and reserved bytes, including its attributed carrier backing. */
        long reservedBytes();
        long netReleasable();
        default Decision decide(long wanted, long minimum) { return decide(wanted, minimum, 0); }
        Decision decide(long wanted, long minimum, long dependent);
        io.zmux.SessionMemory snapshot();
        void workspace(long delta);
        void materialize(long delta);
        void flight(long bytes);
        void received(long buffered, long outstanding);
        /** Starts a short admission transaction without waiting for another owner's settlement. */
        boolean tryBeginSettlement();
        boolean tryReservePacket(long bytes);
        void beginSettlement();
        void endSettlement(Receive outer);
        void afterPackets(Runnable release);
        void packets(long send, long received, long entries, long metadata, long capacity);
        @Override void pinned(long delta);
        /** Publish budget transitions after the loan table has released its monitor. */
        enum Loan {
            GRANTED, GRANTED_CHANGED, REFUSED, REFUSED_CHANGED;
            public boolean granted() { return this == GRANTED || this == GRANTED_CHANGED; }
        }
        Loan borrow(long bytes, long descriptor);
        void publishLoan(Loan result);
        boolean pressure();
        long pressureSequence();
        void releaseStreams(long count, long metadata, long preamble);
        /** Minimum after independent progress may be zero when the send space can return enough. */
        void register(Object request, long bytes, long minimum, long dependent, boolean observer, Runnable retry);
        long offered(Object request);
        /** The commitment that consumes a pending grant. */
        enum Use { PACKET, VIEW, RECEIPT }
        boolean claim(Object request, long amount, Use use);
        void withdraw(Object request);
        boolean grow(long bytes);
        boolean reserveContinuing(long bytes, boolean growth);
        void releaseContinuing(long bytes);
        boolean reserveNative(long bytes);
        void releaseNative(long bytes);
        void capsule(long delta);
        @Override default Receive source() { return this; }
        boolean transfer(io.zmux.internal.buffer.ReadBuf.Move move, io.zmux.internal.buffer.ReadBuf.Account destination, long view);
        boolean reserveForeign(long bytes);
        void releaseForeign(long bytes);
        boolean reserveView(long bytes);
        /**
         * Largest whole-block grant, including any funded offer. Quote leaves the offer intact. With own, for bytes
         * within their stream's credit, the send space pays first; releaseSend returns those.
         */
        long sendBlocks(Object request, long max, long min, int unit, boolean own, boolean quote);
        SendSpace sendSpace();
        /** Moves what is drawn to the budget whatever its limit: the credit behind it is gone. */
        void disownSends();
        /** Lets a registered request take bytes of the send space too, in turn. Blocks, else history. */
        void offerSendSpace(Object request, long bytes, boolean blocks);
        /** Reserves scoreboard storage from the send space, else the budget. */
        boolean reserveHistory(long bytes);
        void releaseHistory(long bytes);
        /** Optional receive views may fall back to the prepaid compact representation. */
        boolean reserveReceiveView(long bytes);
        void releaseView(long bytes);
        /** Returns blocks granted within stream credit. */
        void releaseSend(long bytes);
        /** Charges storage backed by the existing commitment, with lifetime through final release. */
        boolean tryRetainReceive(long bytes);
        void releaseRetainedReceive(long bytes);
        void close();
    }

    /** Releases a previously committed optional allocation. */
    void release(long bytes);

    /** A physical lease may precede session admission. Attachment transfers
     * attribution only; the last physical reference owns the refund. */
    interface Carrier extends Runnable {
        void bind(Receive owner);
        /** Set the live portion of this lease's private history workspace. */
        void history(long bytes);
    }

    /** Atomically commits the shared connection and one private workspace; null when they will not fit. */
    Carrier acquireCarrier(Object connection, long sharedBytes, long privateBytes);
}
