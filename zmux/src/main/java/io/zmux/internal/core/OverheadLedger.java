package io.zmux.internal.core;

import io.zmux.shaping.OverheadMeters;
import io.zmux.shaping.OverheadMeters.Precision;
import io.zmux.shaping.OverheadMeters.Window;
import io.zmux.shaping.ProfileLimits;
import io.zmux.shaping.ShapingLimits;
import io.zmux.shaping.GrantStats;
import java.util.ArrayList;
import java.util.TreeMap;
import java.util.function.LongSupplier;

/** One session clock, one owner. Live reservations survive expiry of their dispatch bin. */
final class OverheadLedger {
    private static final class Bin {
        private long baseline, consumed, unresolved;
        private boolean unknown;
    }

    private final LongSupplier clock;
    private final long origin;
    private final TreeMap<Long, Bin> bins = new TreeMap<>();
    private ShapingLimits.Effective limits;
    private long reserved, measured, handshake, lastDiscarded = -1;
    private long handshakeReserved, handshakeUnresolved;
    private int unknownBins;
    private long changes;
    private final ArrayList<Grant> grants = new ArrayList<>();
    private final GrantTally grantTally = new GrantTally();

    private static final class Grant {
        private final GrantTally origin;
        private final long expires;
        private long available, held;

        Grant(GrantTally origin, long expires, long available) {
            this.origin = origin;
            this.expires = expires;
            this.available = available;
        }
    }

    private static final class GrantPart {
        private final Grant grant;
        private long held;

        GrantPart(Grant grant, long held) { this.grant = grant; this.held = held; }
    }

    void grant(Pipe pipe, long bytes) {
        long expires = Time.add(clock.getAsLong(), Time.mul(limits.policy().windowSeconds(), Time.SECOND));
        GrantTally origin = pipe.grantTally();
        grants.add(new Grant(origin, expires, bytes));
        grantTally.grant(bytes);
        origin.grant(bytes);
        changes++;
    }

    private void expire(Grant grant, long bytes) {
        if (bytes == 0) return;
        grantTally.expire(bytes);
        grant.origin.expire(bytes);
        changes++;
    }

    void expireGrants() {
        if (grants.isEmpty()) return;
        long now = clock.getAsLong();
        grants.removeIf(g -> {
            if (g.available == 0 && g.held == 0) return true;
            if (now < g.expires) return false;
            expire(g, g.available);
            g.available = 0;
            return true;
        });
    }

    GrantStats grants() {
        expireGrants();
        return grantTally.snapshot();
    }

    long revision() { return changes + second(); }

    OverheadLedger(long origin, LongSupplier clock, ShapingLimits.Effective limits) {
        this.origin = origin;
        this.clock = clock;
        this.limits = limits;
    }

    void configure(ShapingLimits.Effective next) {
        prune();
        changes++;
        limits = next;
        prune();
    }

    private long second() { return Math.max(0, clock.getAsLong() - origin) / Time.SECOND; }

    private long prune() {
        long window = limits.policy().windowSeconds();
        if (limits.local() != null) window = Math.max(window, limits.local().windowSeconds());
        long first = second() - window;
        while (!bins.isEmpty() && bins.firstKey() < first) {
            var oldest = bins.pollFirstEntry();
            Bin bin = oldest.getValue();
            if (bin.unknown) unknownBins--;
            if (bin.unknown || bin.consumed != 0) lastDiscarded = Math.max(lastDiscarded, oldest.getKey());
        }
        return first;
    }

    private Window window(ProfileLimits profile) {
        long first = second() - profile.windowSeconds();
        long baseline = 0, used = 0, held = reserved;
        for (var entry : bins.tailMap(first).entrySet()) {
            Bin b = entry.getValue();
            if (entry.getKey() > first) baseline = WireMeter.addSat(baseline, b.baseline);
            used = WireMeter.addSat(used, b.consumed);
            held = WireMeter.addSat(held, b.unresolved);
        }
        return new Window(profile, baseline, profile.allowance(baseline), used, held,
                lastDiscarded < 0 || lastDiscarded < first);
    }

    boolean exact() { prune(); return unknownBins == 0; }

    OverheadMeters snapshot() {
        prune();
        return new OverheadMeters(unknownBins == 0 ? Precision.EXACT : Precision.UNAVAILABLE,
                window(limits.policy()), limits.local() == null ? null : window(limits.local()), measured, handshakeReserved, handshake, handshakeUnresolved);
    }

    private static long remaining(Window w, long ownWindow) {
        if (!w.historyComplete()) return 0;
        long spent = WireMeter.addSat(w.consumedBytes(), w.reservedBytes() - ownWindow);
        if (Long.compareUnsigned(spent, w.allowanceBytes()) >= 0) return 0;
        long left = w.allowanceBytes() - spent;
        return left < 0 ? Long.MAX_VALUE : left;
    }

    long room() { return room(0); }

    private long room(long ownWindow) {
        prune();
        if (unknownBins != 0) return 0;
        long room = remaining(window(limits.policy()), ownWindow);
        if (limits.local() != null) room = Math.min(room, remaining(window(limits.local()), ownWindow));
        expireGrants();
        for (var grant : grants) room = Time.add(room, grant.available);
        return room;
    }

    void handshake(long bytes) { changes++; handshake = WireMeter.addSat(handshake, bytes); }

    /** A handed-off Establish write can predate the session's first second. */
    void transferHandshake(long baseline, int extra, long age) {
        long first = prune();
        long second = Math.floorDiv(Time.sub(Time.sub(clock.getAsLong(), origin), age), Time.SECOND);
        if (baseline != 0 && second >= first) {
            var bin = bins.computeIfAbsent(second, ignored -> new Bin());
            bin.baseline = WireMeter.addSat(bin.baseline, baseline);
        }
        handshake(extra);
    }

    final class HandshakeReservation {
        private final int size, fixed;
        private final HandshakePlans.Padding padding;
        private final boolean atomic;
        private final Reservation baseline;
        private final OutputObservation.Dispatch output;
        private int prefix, covered;
        private boolean closed;

        HandshakeReservation(int size, int fixed, HandshakePlans.Padding padding, boolean atomic, OutputObservation observation) {
            if (padding.offset() > size - padding.length() || fixed < 0) throw new IllegalArgumentException("invalid handshake layout");
            this.size = size;
            this.fixed = fixed;
            this.padding = padding;
            this.atomic = atomic;
            handshakeReserved = Math.addExact(handshakeReserved, padding.length());
            output = observation == null ? null : observation.submit((long) size + fixed);
            baseline = reserve(0);
            baseline.commit();
            changes++;
        }

        void report(int confirmed, boolean terminal, boolean unknown) {

            if (closed) return;
            if (confirmed < 0 || confirmed > size || (atomic && confirmed != 0 && confirmed < size)) {
                unknown = true;
                confirmed = prefix;
            }
            int proved = Math.max(prefix, confirmed);
            int extra = Math.clamp(proved - padding.offset(), 0, padding.length());
            int delta = extra - covered;
            long base = proved - prefix - delta + (proved == size && prefix < size ? (long) fixed : 0);
            if (output != null) output.progress(base + delta, terminal);
            handshakeReserved -= delta;
            handshake(delta);
            prefix = proved;
            covered = extra;
            if (terminal) {
                int left = padding.length() - covered;
                handshakeReserved -= left;
                if (unknown) handshakeUnresolved = WireMeter.addSat(handshakeUnresolved, left);
                baseline.settle(base, 0, false);
                closed = true;
            } else {
                baseline.progress(base, 0);
            }
        }
    }

    Reservation reserve(long extra) { return reserve(extra, null); }

    Reservation reserve(long extra, Pipe pipe) {
        if (extra < 0 || (extra != 0 && extra > room())) throw new IllegalStateException("layout exceeds shaping allowance");
        if (extra != 0) changes++;
        return new Reservation(extra, pipe);
    }

    final class Reservation {
        private long amount;
        private long granted;
        private long dispatch = -1;
        private boolean closed;
        private ArrayList<GrantPart> parts;
        private final Pipe pipe;

        private Reservation(long amount, Pipe pipe) {
            this.amount = amount;
            this.pipe = pipe;
            holdGrants();
            reserved = Math.addExact(reserved, amount - granted);
        }

        private void holdGrants() {
            if (granted == amount) return;
            for (var grant : grants) {
                long take = Math.min(grant.available, amount - granted);
                if (take == 0) continue;
                if (parts == null) parts = new ArrayList<>();
                parts.add(new GrantPart(grant, take));
                grant.available -= take;
                grant.held += take;
                granted += take;
                if (granted == amount) break;
            }
        }

        /** Re-admit a parked len request against the current windows, excluding its own held amount. */
        boolean reconcile() {
            long ownWindow = amount - granted;
            if (!exact() || ownWindow > room(ownWindow)) return false;
            long before = granted;
            holdGrants();
            reserved -= granted - before;
            return true;
        }

        private void returnGrants() {
            if (parts == null) return;
            long now = clock.getAsLong();
            for (var part : parts.reversed()) {
                part.grant.held -= part.held;
                if (now >= part.grant.expires) expire(part.grant, part.held);
                else part.grant.available += part.held;
            }
            parts.clear();
        }

        private void useGrants(long bytes) {
            if (bytes == 0) return;
            granted -= bytes;
            for (var part : parts) {
                long used = Math.min(bytes, part.held);
                part.held -= used;
                part.grant.held -= used;
                bytes -= used;
                if (bytes == 0) break;
            }
        }

        void release() {
            if (closed || dispatch >= 0) throw new IllegalStateException("reservation already submitted or released");
            if (amount != 0) changes++;
            reserved -= amount - granted;
            returnGrants();
            closed = true;
        }

        /** Combine reservations that will share the same carrier receipt. */
        void absorb(Reservation other) {
            if (dispatch >= 0 || other.dispatch >= 0 || closed || other.closed || pipe != other.pipe)
                throw new IllegalStateException("reservations have different owners or dispatches");
            amount += other.amount;
            granted += other.granted;
            if (other.parts != null) {
                if (parts == null) parts = other.parts;
                else parts.addAll(other.parts);
            }
            other.closed = true;
        }

        void commit() {
            if (closed || dispatch >= 0) throw new IllegalStateException("reservation already submitted or released");
            // Layout and submission share an owner turn. Held plans release their estimate before final sizing.
            dispatch = second();
        }

        void settle(long baseline, long extra, boolean unknown) {
            settle(baseline, extra, unknown, Long.MAX_VALUE);
        }

        void settle(long baseline, long extra, boolean unknown, long unknownLimit) {
            report(baseline, extra, true, unknown, unknownLimit);
        }

        void progress(long baseline, long extra) {
            report(baseline, extra, false, false, 0);
        }

        private void report(long baseline, long extra, boolean terminal, boolean unknown, long unknownLimit) {
            if (closed) return;
            if (dispatch < 0 || extra < 0 || extra > amount) throw new IllegalStateException("invalid shaping receipt");
            changes++;
            closed = terminal;
            long grantUsed = Math.min(extra, granted);
            long windowUsed = extra - grantUsed;
            reserved -= terminal ? amount - granted : windowUsed;
            amount -= extra;
            useGrants(grantUsed);
            long uncertain = Math.min(unknownLimit, amount);
            long unresolved = Math.max(0, uncertain - granted);
            if (extra != 0) {
                grantTally.prove(grantUsed, windowUsed);
                if (pipe != null) pipe.grantTally().prove(grantUsed, windowUsed);
            }
            if (terminal) {
                if (unknown) useGrants(Math.min(granted, uncertain));
                returnGrants();
            }
            measured = WireMeter.addSat(measured, extra);
            if (dispatch < prune()) {
                if (windowUsed != 0 || unknown) lastDiscarded = Math.max(lastDiscarded, dispatch);
                return;
            }
            if ((baseline | windowUsed) == 0 && !unknown) return;
            Bin b = bins.computeIfAbsent(dispatch, ignored -> new Bin());
            b.baseline = WireMeter.addSat(b.baseline, baseline);
            b.consumed = WireMeter.addSat(b.consumed, windowUsed);
            if (unknown) {
                if (!b.unknown) unknownBins++;
                b.unknown = true;
                b.unresolved = WireMeter.addSat(b.unresolved, unresolved);
            }
        }
    }
}
