package io.zmux.internal.core;

import io.zmux.internal.memory.SharedMemory;

/** ACK Time observations for one ordered inbound lane. */
final class ReceiveTiming {
    // Only candidates for the window minimum need an offset and SRTT.
    // Keep older receipt times in a dense FIFO for exact window counts.
    // Four inline times cover short setup exchanges without a FIFO page.
    private static final int SLOTS = 64;
    private static final int OBSERVATION_BYTES = 64;

    private static final class Receipts {
        private final long[] times;
        private int start, end;
        private Receipts next;

        Receipts(int slots) { times = new long[slots]; }

        // Page, link, indices and array header, including alignment.
        static int charge(int slots) { return 64 + slots * Long.BYTES; }
    }

    private static final class Observation {
        private long at, offset, srtt;
        private Observation smaller, larger;

        boolean dominatedBy(long time, long delta) {
            return delta < offset || (delta == offset && time % Time.MICROSECOND <= at % Time.MICROSECOND);
        }
    }

    enum Update { REPEATED, OBSERVED, RESET }

    record Estimate(long at, long expires, long queue, long downlink) {}

    private final SharedMemory.Receive budget;
    private Receipts tail; // Circular FIFO, tail.next is the oldest page.
    private Observation minimum, last;
    private long peerTime = -1;
    private long receipt, previous, third, fourth, generation;
    private long incompleteUntil = Long.MIN_VALUE;
    private int count;

    ReceiveTiming(SharedMemory.Receive budget) { this.budget = budget; }

    long generation() { return generation; }

    int count() { return count; }

    void clear() {
        long bytes = 0;
        while (tail != null) bytes += removePage();
        while (minimum != null) {
            minimum = minimum.larger;
            bytes += OBSERVATION_BYTES;
        }
        last = null;
        count = 0;
        refund(bytes);
    }

    private int removePage() {
        Receipts first = tail.next;
        if (first == tail) tail = null;
        else tail.next = first.next;
        return Receipts.charge(first.times.length);
    }

    private void refund(long bytes) {
        if (bytes > 0 && budget != null) budget.releaseView(bytes);
    }

    Update observe(long now, long timestamp, long srtt, long window) {
        if (timestamp == peerTime) return Update.REPEATED;
        boolean reset = false;
        if (peerTime >= 0) {
            long peerElapsed = timestamp - peerTime;
            long elapsed = Time.sub(now, receipt);
            long allowance = Math.max(Time.SECOND, Time.mul(srtt, 4));
            long drift = Math.ceilDiv(elapsed, 2_000 * Time.MICROSECOND);
            long allowedPeerElapsed = Time.add(Time.add(elapsed, allowance), drift * Time.MICROSECOND);
            reset = peerElapsed < 0 || peerElapsed > allowedPeerElapsed / Time.MICROSECOND;
            if (reset) {
                clear();
                incompleteUntil = Long.MIN_VALUE;
                generation++;
            }
        }
        peerTime = timestamp;
        expire(now, window);
        if (!append(now, timestamp, srtt)) {
            // The ACK must still progress. A missing minimum makes the
            // estimate unknown until this receipt leaves the window.
            clear();
            incompleteUntil = Time.add(now, window);
        }
        fourth = third;
        third = previous;
        previous = receipt;
        receipt = now;
        return reset ? Update.RESET : Update.OBSERVED;
    }

    private boolean append(long now, long timestamp, long srtt) {
        long offset = now / Time.MICROSECOND - timestamp;
        int slots = 0;
        if (count >= 4 && (tail == null || tail.end == tail.times.length)) {
            // Start small for setup traffic, then amortize long histories.
            slots = tail == null ? 4 : Math.min(SLOTS, tail.times.length * 2);
        }
        boolean reuse = last != null && last.dominatedBy(now, offset);
        int charge = (slots == 0 ? 0 : Receipts.charge(slots)) + (reuse ? 0 : OBSERVATION_BYTES);
        if (charge != 0 && budget != null && !budget.reserveReceiveView(charge)) return false;
        if (slots != 0) {
            var next = new Receipts(slots);
            next.next = tail == null ? next : tail.next;
            if (tail != null) tail.next = next;
            tail = next;
        }
        if (count >= 4) tail.times[tail.end++] = fourth;

        // A newer equal or smaller offset outlives the old tail. Reuse
        // its paid node and retire any other candidates it supersedes.
        Observation point = reuse ? last : new Observation();
        Observation before = reuse ? last.smaller : last;
        long released = 0;
        while (before != null && before.dominatedBy(now, offset)) {
            before = before.smaller;
            released += OBSERVATION_BYTES;
        }
        point.at = now;
        point.offset = offset;
        point.srtt = srtt;
        point.smaller = before;
        if (before == null) minimum = point;
        else before.larger = point;
        last = point;
        count++;
        refund(released);
        return true;
    }

    // Active lanes expire on each ACK. One quiet-window deadline releases
    // the rest without scheduling a separate wakeup for every receipt.
    long expire(long now, long window) {
        if (last == null) return Time.NEVER;
        long deadline = Time.add(last.at, window);
        if (now >= deadline) {
            clear();
            return Time.NEVER;
        }
        long released = 0;
        while (tail != null) {
            Receipts first = tail.next;
            if (now < Time.add(first.times[first.start], window)) break;
            count--;
            if (++first.start == first.end) released += removePage();
        }
        if (count == 4 && now >= Time.add(fourth, window)) count--;
        if (count == 3 && now >= Time.add(third, window)) count--;
        if (count == 2 && now >= Time.add(previous, window)) count--;
        while (minimum != last && now >= Time.add(minimum.at, window)) {
            minimum = minimum.larger;
            minimum.smaller = null;
            released += OBSERVATION_BYTES;
        }
        refund(released);
        return deadline;
    }

    Estimate estimate(long now, long window) {
        expire(now, window);
        if (count < 2 || now < incompleteUntil) return null;
        long supports = Math.min(previous, minimum.at);
        long queue = Time.add(Time.mul(last.offset - minimum.offset, Time.MICROSECOND),
                last.at % Time.MICROSECOND - minimum.at % Time.MICROSECOND);
        long downlink = minimum.srtt < 0 ? -1 : Time.add(minimum.srtt / 2, queue);
        return new Estimate(last.at, Time.add(supports, window), queue, downlink);
    }
}
