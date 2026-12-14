package io.zmux.internal.core;

import io.zmux.internal.memory.SharedMemory;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.TreeMap;
import java.util.function.Predicate;
import java.util.List;
import java.util.Objects;

/** Retains published sample identities until their own expiry or withdrawal. */
final class QualityEvidence {
    // Identity is monotone across all fields. One search node covers a page of
    // observations. Build the index only for published references.
    private static final class Samples {
        private Object value;
        private PathEvidence.Sample current;
        private static final int SLOTS = 64;
        // Each sample and reference fit in 80 B. The page, array headers, tree entry and key share 256 B.
        private static final long PAGE_BYTES = SLOTS * 80L + 256;
        private static final class Page {
            final PathEvidence.Sample[] entries = new PathEvidence.Sample[SLOTS];
            int size;
            long expires = Long.MAX_VALUE;
        }
        private TreeMap<Long, Page> pages;
        private Page tail;
        private long earliest = Long.MAX_VALUE;
        private SharedMemory.Receive account;

        boolean publish(PathEvidence.Sample sample, SharedMemory.Receive budget) {
            if (tail != null && tail.entries[tail.size - 1] == sample) return true;
            if (tail == null || tail.size == tail.entries.length) {
                if (budget != null && !budget.reserveReceiveView(PAGE_BYTES)) return false;
                account = budget;
                tail = new Page();
                if (pages == null) pages = new TreeMap<>();
                pages.put(sample.identity(), tail);
            }
            tail.entries[tail.size++] = sample;
            tail.expires = Math.min(tail.expires, sample.validUntil());
            earliest = Math.min(earliest, tail.expires);
            return true;
        }

        void clear() {
            if (pages == null) return;
            long bytes = pages.size() * PAGE_BYTES;
            tail = null;
            pages = null;
            earliest = Time.NEVER;
            if (account != null && bytes != 0) account.releaseView(bytes);
        }

        boolean contains(PathEvidence.Sample sample) {
            if (pages == null) return false;
            var entry = pages.floorEntry(sample.identity());
            if (entry == null) return false;
            var page = entry.getValue();
            int lo = 0, hi = page.size;
            while (lo < hi) {
                int mid = (lo + hi) >>> 1;
                var candidate = page.entries[mid];
                if (candidate.identity() < sample.identity()) lo = mid + 1;
                else if (candidate.identity() > sample.identity()) hi = mid;
                else return candidate.equals(sample);
            }
            return false;
        }

        void expire(long now) {
            if (earliest <= now) prune(now, null);
        }

        void prune(long now, Predicate<PathEvidence.Sample> invalid) {
            if (pages == null) return;
            earliest = Long.MAX_VALUE;
            for (var it = pages.values().iterator(); it.hasNext();) {
                Page page = it.next();
                if (invalid != null || page.expires <= now) {
                    int kept = 0;
                    page.expires = Long.MAX_VALUE;
                    for (int i = 0; i < page.size; i++) {
                        var sample = page.entries[i];
                        if (invalid != null ? invalid.test(sample) : sample.validUntil() <= now) continue;
                        page.entries[kept++] = sample;
                        page.expires = Math.min(page.expires, sample.validUntil());
                    }
                    java.util.Arrays.fill(page.entries, kept, page.size, null);
                    page.size = kept;
                    if (kept == 0) {
                        if (page == tail) tail = null;
                        it.remove();
                        if (account != null) account.releaseView(PAGE_BYTES);
                    }
                }
                earliest = Math.min(earliest, page.expires);
            }
            if (pages.isEmpty()) pages = null;
        }
    }

    private EnumMap<PathEvidence.Field, Samples> fields;
    private long generation, identity;

    void clear() {
        if (fields != null) {
            for (var samples : fields.values()) samples.clear();
            fields.clear();
        }
    }

    boolean observe(PathEvidence quality, PathEvidence.Loss loss, long now) {
        long before = identity;
        if (generation != quality.generation()) {
            clear();
            generation = quality.generation();
        }
        observeTiming(PathEvidence.Field.CURRENT_RTT, quality.currentRtt().orElse(null), now);
        observeTiming(PathEvidence.Field.BASELINE_RTT, quality.baselineRtt().orElse(null), now);
        var delivery = quality.delivery().orElse(null);
        observe(PathEvidence.Field.DELIVERY, delivery, delivery == null ? 0 : delivery.end(),
                delivery == null ? 0 : delivery.validUntil(), null, 0, now);
        observe(PathEvidence.Field.LOSS, loss, loss == null ? 0 : loss.sampledAt(), loss == null ? 0 : loss.validUntil(),
                loss == null ? null : loss.connection(), loss == null ? 0 : loss.counterGeneration(), now);
        return identity != before;
    }

    private void observeTiming(PathEvidence.Field field, PathEvidence.Timing sample, long now) {
        observe(field, sample, sample == null ? 0 : sample.sampledAt(), sample == null ? 0 : sample.validUntil(), null, 0, now);
    }

    private void observe(PathEvidence.Field field, Object value, long at, long expires, Object connection,
                         long counterGeneration, long now) {
        if (value == null) {
            var old = fields == null ? null : fields.remove(field);
            if (old != null) {
                old.clear();
                identity = Math.incrementExact(identity);
            }
            return;
        }
        var state = fields == null ? null : fields.get(field);
        if (state == null) state = new Samples();
        else if (!Objects.equals(state.current.connection(), connection)
                || state.current.counterGeneration() != counterGeneration) state.clear();
        else {
            state.expire(now);
            if (state.value.equals(value)) return;
        }
        var next = new PathEvidence.Sample(field, Math.incrementExact(identity), at, expires, connection, counterGeneration);
        record(state, value, next);
    }

    private void record(Samples state, Object value, PathEvidence.Sample next) {
        if (state.current == null) {
            if (fields == null) fields = new EnumMap<>(PathEvidence.Field.class);
            fields.put(next.field(), state);
        }
        state.value = value;
        state.current = next;
        identity = next.identity();
    }

    /** Receive references remain valid independently of later observations in the same attachment. */
    PathEvidence.Sample observeReceive(PathEvidence.Field field, Object value, long at, long expires,
                                       long subGeneration, long now, SharedMemory.Receive budget) {
        var state = fields == null ? null : fields.get(field);
        if (state == null) state = new Samples();
        state.expire(now);
        var current = state.current;
        if (current != null && state.value.equals(value) && current.sampledAt() == at
                && current.validUntil() == expires && current.counterGeneration() == subGeneration
                && state.contains(current)) return current;
        var next = new PathEvidence.Sample(field, Math.incrementExact(identity), at, expires, null, subGeneration);
        if (!state.publish(next, budget)) return null;
        record(state, value, next);
        return next;
    }

    void invalidate(PathEvidence.Field field, long subGeneration) {
        var state = fields == null ? null : fields.get(field);
        if (state != null) state.prune(0, sample -> sample.counterGeneration() == subGeneration);
    }

    // ACKs can replace the current value many times between snapshots. Only
    // a reference issued to an observer needs to survive the next update.
    List<PathEvidence.Sample> latest(SharedMemory.Receive budget) {
        if (fields == null) return List.of();
        var published = new ArrayList<PathEvidence.Sample>(fields.size());
        for (var f : fields.values()) if (f.publish(f.current, budget)) published.add(f.current);
        return List.copyOf(published);
    }

    long expire(long now) {
        long next = Time.NEVER;
        if (fields != null) for (var field : fields.values()) {
            field.expire(now);
            next = Math.min(next, field.earliest);
        }
        return next;
    }

    boolean contains(PathEvidence.Sample sample, long now) {
        if (fields == null) return false;
        var field = fields.get(sample.field());
        return field != null && sample.validUntil() > now && field.contains(sample);
    }
}
