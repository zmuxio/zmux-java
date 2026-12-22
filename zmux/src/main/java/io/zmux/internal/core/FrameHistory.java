package io.zmux.internal.core;

import io.zmux.internal.buffer.WriteWorkspace;
import io.zmux.internal.util.Num;
import io.zmux.internal.util.Seq;
import java.util.Collections;
import java.util.Iterator;

/** A lane indexes in-flight frames. Payload lives in the send queue. */
final class FrameHistory implements Iterable<Retained> {
    static final int SLOTS = 4;
    // Retained descriptor, sample, constrained interval and queue slots,
    // plus fourfold ring slack for a segment triple and three marks.
    private static final long RECORDS = 192L + 144 + 32;
    static final long SLOT_BYTES = RECORDS + 32 + 4 * 6 * Long.BYTES;
    // Three short paged queues (directory and two boundary pages each),
    // four ring headers, warm capacity through PAGE and the initial handoff.
    static final long FLOOR = SLOTS * RECORDS
            + 3L * (24 + 2 * (16 + PagedQueue.PAGE * Integer.BYTES)) + 4 * 24
            + 6L * Long.BYTES * PagedQueue.PAGE;
    private boolean active;

    void activate(ConnFlow conn) {
        if (active) return;
        active = true;
        owner = conn;
        // Hosted lanes already hold a physical history lease. A core-only
        // lane draws its minimum from the session's progress workspace.
        workspace(FLOOR);
    }

    private void workspace(long delta) {
        if (backing != null && backing.history(delta > 0 ? FLOOR : 0)) return;
        var account = owner.receiveAccount();
        if (account != null) account.workspace(delta);
    }

    // Additional descriptors belong to the sending account through ACK.
    private int capacity = SLOTS;
    private ConnFlow owner;

    int capacity() { return capacity; }

    private int size() { return entries == null ? 0 : entries.size(); }

    private int usage(Pipe.OutLane lane, int samples) {
        return Math.max(Math.max(samples, size()), lane.historySize());
    }

    void prepare(ConnFlow conn, int pieces) {
        int extra = Math.min(Batch.MAX_CODEC_ENTRIES, pieces) - room();
        if (extra > 0 && capacity <= Integer.MAX_VALUE - extra && conn.growOptional(extra * SLOT_BYTES)) {
            owner = conn;
            capacity += extra;
        }
    }

    /** Reserve ahead of the next handoff. Denial leaves the normal ACK-only path available. */
    void extend(ConnFlow conn, Pipe.OutLane lane, int samples) {
        if (usage(lane, samples) < capacity - 1) return;
        int step = Math.min(PagedQueue.PAGE, Integer.MAX_VALUE - capacity);
        if (step > 0 && conn.growOptional(step * SLOT_BYTES)) {
            owner = conn;
            capacity += step;
        }
    }

    void trim(Pipe.OutLane lane, int samples) {
        if (capacity == SLOTS) return;
        int used = usage(lane, samples);
        int next = capacity;
        if (used == 0) next = SLOTS;
        else if (owner.underPressure()) next = Num.clamp(used + 2, SLOTS, capacity);
        else while (next > SLOTS && used <= next / 4) next = Math.max(SLOTS, next / 2);
        if (next < capacity) shrink(next);
    }

    private void shrink(int next) {
        long refund = (capacity - next) * SLOT_BYTES;
        capacity = next;
        owner.releaseOptional(refund);
        if (capacity == SLOTS && !active) owner = null;
    }

    private PagedQueue<Retained> entries;
    private int chargeAt;
    private WriteWorkspace backing;

    void attach(WriteWorkspace workspace) {
        if (backing != null) return;
        if (workspace.tryTake()) {
            backing = workspace;
            if (active && backing.history(FLOOR) && owner.receiveAccount() != null)
                owner.receiveAccount().workspace(-FLOOR);
        }
    }

    int room() { return capacity - size(); }

    void add(Retained entry) {
        if (room() == 0) throw new IllegalStateException("frame history space was not reserved");
        if (entries == null) entries = new PagedQueue<>();
        entries.add(entry);
    }

    Retained first() { return entries == null || entries.isEmpty() ? null : Seq.first(entries); }

    void removeFirst() {
        Seq.first(entries).forgetPrefix();
        entries.discard(1);
        if (chargeAt > 0) chargeAt--;
    }

    // Keep a partial record under the cursor. Wrap on a miss when streams
    // are replayed in a different order from the original handoffs.
    long resendEnd(long id, long start, long end, boolean scan) {
        int count = size();
        int at = chargeAt;
        for (int left = scan ? count : Math.min(1, count); left > 0; left--) {
            if (at == count) at = 0;
            var entry = entries.get(at++);
            var d = entry.d;
            if (!entry.reinjected() || d.kind() != FrameDesc.Kind.STREAM || d.id() != id
                    || d.off() > start || d.off() + d.n() <= start) continue;
            long limit = d.off() + d.n();
            chargeAt = end < limit ? at - 1 : at;
            return Math.min(end, limit);
        }
        return start;
    }

    void retire() {
        if (entries != null) for (Retained entry : entries) entry.forgetPrefix();
        entries = null;
        chargeAt = 0;
        if (capacity != SLOTS) shrink(SLOTS);
        if (active) workspace(-FLOOR);
        active = false;
        owner = null;
        if (backing != null) {
            backing.giveBack(null, false);
            backing = null;
        }
    }

    @Override public Iterator<Retained> iterator() {
        return entries == null ? Collections.emptyIterator() : entries.iterator();
    }
}
