package io.zmux.control;

import static io.zmux.control.Ports.ACCESS;

import io.zmux.Directions;
import io.zmux.MemberId;
import io.zmux.ZmuxSession;

import io.zmux.internal.core.SessionCapacity.MemberHealth;
import io.zmux.internal.core.Time;
import java.util.HashMap;
import java.util.Map;

/** Reduces confirmed members' service edges on the session owner. */
final class MemberFeedback {
    private static final long UNSET = Time.NEVER;
    private static final Runnable INACTIVE = () -> {};

    private static final class Member {
        final Candidate candidate;
        final long windowLength;
        boolean stable, failedRound;
        long window, exposure = UNSET;

        Member(Candidate candidate, long window, long windowLength, boolean stable) {
            this.candidate = candidate;
            this.window = window;
            this.windowLength = windowLength;
            this.stable = stable;
        }
    }

    private final SessionController controller;
    private final ZmuxSession session;
    private final Map<MemberId, Member> known = new HashMap<>();
    private Runnable cancel = INACTIVE;
    private long scheduled = UNSET;
    // Drops since the last member gain and, during an outage, every failure committed without a usable pipe.
    private final CarrierCache.Outage outage;

    MemberFeedback(SessionController controller, ZmuxSession session) {
        this.controller = controller;
        this.session = session;
        outage = new CarrierCache.Outage(controller.cache);
    }

    /** The outage journal after recording whether any attached pipe carries a direction. */
    CarrierCache.Outage outage() {
        outage.observe(ACCESS.driver(session).core().capacity().covered() != Directions.NONE);
        return outage;
    }

    void start() {
        ACCESS.driver(session).core().memberFeedback(this::observe);
        ACCESS.driver(session).core().performanceFeedback((id, at, validUntil, rtt, rate) -> {
            var member = known.get(id);
            if (member == null) return;
            var c = member.candidate;
            controller.cache.report(c.cacheKey(), c.kind(), c.variant(), CarrierCache.Outcome.PERFORMANCE,
                    new CarrierCache.Observation(ACCESS.wallTime(controller.clock(), at), java.time.Duration.ZERO,
                            rtt, rate, java.time.Duration.ofNanos(validUntil - at), CarrierCache.MeasurementSource.PROTOCOL));
        });
        track();
    }

    /** Observes the members that carry a registered candidate and are not known yet. */
    void track() {
        long now = ACCESS.driver(session).core().now();
        for (var member : ACCESS.driver(session).core().capacity().members()) {
            if (known.containsKey(member.id())) continue;
            var edge = new MemberHealth(member.id(), member.candidate(), member.expected(), member.covered(), member.stable(),
                    now, false, false, null);
            // A held member covers nothing yet, but its observation window starts now.
            if (member.complete()) begin(edge);
            observe(edge);
        }
    }

    void takeOver(MemberFeedback previous) {
        long at = ACCESS.driver(session).core().now();
        previous.cancel.run();
        outage.adopt(previous.outage);
        for (var row : previous.known.entrySet()) {
            var member = row.getValue();
            previous.advance(member, at);
            var candidate = controller.candidate(member.candidate.id());
            // The member keeps the key it was started or bound with, also under a controller that keys the candidate otherwise.
            if (previous.controller.cache == controller.cache && candidate != null) {
                known.put(row.getKey(), member);
                continue;
            }
            previous.closeExposure(member, at);
            previous.health(member, null);
            if (candidate != null) {
                var next = new Member(member.candidate, member.window, member.windowLength, member.stable);
                next.failedRound = member.failedRound;
                if (member.stable) {
                    if (next.window == UNSET) next.exposure = at;
                    health(next, at);
                }
                known.put(row.getKey(), next);
            }
        }
        previous.known.clear();
        start();
        arm();
    }

    void observe(MemberHealth edge) {
        observeEdge(edge);
        outage();
    }

    private static boolean stable(MemberHealth edge) {
        return edge.covered() == edge.expected() && edge.stable() == edge.expected();
    }

    /** Starts the observation window of a member; null when its candidate is not registered here. */
    private Member begin(MemberHealth edge) {
        var candidate = controller.candidate(edge.candidate());
        if (candidate == null) return null;
        boolean stable = stable(edge);
        long window = Time.nanos(controller.cache.config().dropWindow());
        var member = new Member(candidate, Time.add(edge.at(), window), window, stable);
        known.put(edge.id(), member);
        if (stable) health(member, edge.at());
        return member;
    }

    private void observeEdge(MemberHealth edge) {
        Member member = known.get(edge.id());
        boolean full = edge.covered() == edge.expected();
        boolean stable = stable(edge);
        long at = edge.at();
        if (member == null) {
            if (!edge.failed() && (edge.covered() == Directions.NONE || edge.retired())) return;
            member = begin(edge);
            if (member == null) return;
        }
        advance(member, at);
        if (edge.failed() && !member.failedRound) {
            member.failedRound = true;
            var outcome = member.window == UNSET ? CarrierCache.Outcome.LATE_DROP : CarrierCache.Outcome.SHORT_DROP;
            // A drop stays retractable until the session regains a member without an outage in between.
            controller.reportFault(member.candidate, outcome, at, edge.episode(), outage);
            member.window = UNSET;
        }
        if (member.stable && (!stable || edge.retired())) {
            closeExposure(member, at);
            health(member, null);
        } else if (!member.stable && stable && !edge.retired()) {
            if (member.window == UNSET) member.exposure = at;
            health(member, at);
            outage.connected();
        }
        if (full && !edge.failed()) member.failedRound = false;
        member.stable = stable;
        if (edge.retired()) known.remove(edge.id());
        arm();
    }

    /** Ends the observation of a member returned to the host, which is no failure. */
    void forget(MemberId id) {
        var member = known.remove(id);
        if (member == null) return;
        end(member, ACCESS.driver(session).core().now());
        arm();
    }

    private void end(Member member, long at) {
        advance(member, at);
        health(member, null);
        closeExposure(member, at);
    }

    private void advance(Member member, long at) {
        if (member.window != UNSET && at >= member.window) {
            if (member.stable) {
                controller.report(member.candidate, CarrierCache.Outcome.SURVIVED, member.window, member.windowLength);
                member.exposure = member.window;
            }
            member.window = UNSET;
        }
    }

    private void health(Member member, Long since) {
        var candidate = member.candidate;
        controller.cache.memberHealth(new CarrierCache.Key(candidate.cacheKey(), candidate.kind(), candidate.variant()),
                member, since);
    }

    private void closeExposure(Member member, long at) {
        if (at > member.exposure) {
            controller.report(member.candidate, CarrierCache.Outcome.LIFETIME, at, at - member.exposure);
        }
        member.exposure = UNSET;
    }

    private void arm() {
        long earliest = UNSET;
        for (Member member : known.values()) earliest = Math.min(earliest, member.window);
        if (earliest == scheduled) return;
        cancel.run();
        scheduled = earliest;
        cancel = earliest == UNSET ? INACTIVE : ACCESS.driver(session).capacityDeadline(earliest, () -> {
            scheduled = UNSET;
            long now = ACCESS.driver(session).now();
            for (Member member : known.values()) advance(member, now);
            arm();
        });
    }

    void close() {
        ACCESS.driver(session).core().memberFeedback(null);
        ACCESS.driver(session).core().performanceFeedback(null);
        cancel.run();
        long at = ACCESS.driver(session).now();
        for (Member member : known.values()) end(member, at);
        known.clear();
        // Without a success the provisional failures become final. The finished journal stays installed so a
        // failure settled concurrently with the detach is committed as an ordinary fault, never lost.
        outage.finish();
    }
}
