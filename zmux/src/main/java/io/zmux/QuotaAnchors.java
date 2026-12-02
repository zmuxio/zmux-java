package io.zmux;

import io.zmux.internal.core.Time;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * The anchor candidates of one binding's quotas with carrier affinity. The state is process-local and never
 * part of the carrier cache. The binding's planner calls
 * it while the session owner is not running its commits, and {@link #observe} inside an owner commit, so accesses
 * are ordered by the owner hand-off.
 */
final class QuotaAnchors {
    record Key(String group, String quota) {}

    /** One anchor change, published as {@link SessionEvent.QuotaCarrierChanged}. */
    record Change(Key key, String from, String to, AffinityCause cause, CarrierCache.Suppression blocker) {}

    /** A start for a quota's deficit, or a wait until {@code retry} (null without a known time). */
    record Growth(SessionController.Candidate candidate, Long retry, boolean hostWait, boolean avoided) {}

    /** A planned replacement of {@code drain} by a member of {@code add}, or a wake time without one. */
    record Maintenance(SessionController.Candidate add, MemberId drain, Long retry, boolean hostWait) {}

    /** The controller's existing ranking, admission blockers, host waits and upgrade gate. */
    interface Ports {
        long now();
        SessionController.Candidate candidate(String id);
        /** Ordinary ranking: standby, tier, score under D160, then registration order. */
        List<SessionController.Candidate> ranked(List<String> ids);
        int registration(String id);
        /** The carrier blocker that makes the candidate unavailable for the quota, or null. */
        CarrierCache.Suppression unavailable(SessionController.Candidate candidate, SessionTarget.Quota quota);
        long retryDelay(SessionController.Candidate candidate);
        /** The host's later earliest start for the candidate, or null. */
        Long dialAfter(SessionController.Candidate candidate, long now);
        /** See {@link CarrierCache#returnSince}. */
        Long returnSince(SessionController.Candidate candidate);
        boolean upgradeGate(SessionController.Candidate candidate, SessionController.Candidate current, long now);
    }

    /** The controller-backed ports of one binding. */
    static Ports ports(SessionController controller, java.util.function.Supplier<CapacitySnapshot> capacity,
                       java.util.function.ToLongFunction<SessionController.Candidate> dialAfter) {
        return new Ports() {
            @Override public long now() { return controller.clock().now(); }
            @Override public SessionController.Candidate candidate(String id) { return controller.candidate(id); }
            @Override public List<SessionController.Candidate> ranked(List<String> ids) { return controller.ranked(ids); }
            @Override public int registration(String id) { return controller.registration(id); }
            @Override public CarrierCache.Suppression unavailable(SessionController.Candidate c, SessionTarget.Quota quota) {
                if (!quota.candidates().contains(c.id())) return CarrierCache.Suppression.STALE;
                if (!SessionController.includes(c.member().directions(), quota.directions())) return CarrierCache.Suppression.COVERAGE;
                long retry = controller.retryDelay(c);
                if (retry != 0) {
                    var reason = controller.admission(c, false, Time.NEVER);
                    // An authenticated peer retry or a protocol refusal backoff, otherwise ordinary cooldown.
                    return reason == CarrierCache.Suppression.RETRY_AFTER || controller.cache.refusalBackoff(SessionController.key(c))
                            ? CarrierCache.Suppression.RETRY_AFTER : CarrierCache.Suppression.COOLING;
                }
                var allowed = capacity.get().topology().getOrDefault(c.id(), Directions.BOTH);
                // Topology exclusion and withdrawn authorization (no direction allowed) alike.
                return SessionController.includes(allowed, c.member().directions()) ? null : CarrierCache.Suppression.UNAUTHORIZED;
            }
            @Override public long retryDelay(SessionController.Candidate c) { return controller.retryDelay(c); }
            @Override public Long dialAfter(SessionController.Candidate c, long now) {
                long after = dialAfter.applyAsLong(c);
                return now < after ? after : null;
            }
            @Override public Long returnSince(SessionController.Candidate c) { return controller.cache.returnSince(SessionController.key(c)); }
            @Override public boolean upgradeGate(SessionController.Candidate c, SessionController.Candidate current, long now) {
                return controller.upgradeGate(c, current, now);
            }
        };
    }

    private static final class State {
        String anchor;
        boolean adopt = true;
        // A start that changes the anchor once its member confirms.
        String pending;
        AffinityCause pendingCause;
        CarrierCache.Suppression pendingBlocker;

        void plan(String candidate, AffinityCause cause, CarrierCache.Suppression blocker) {
            pending = candidate;
            pendingCause = cause;
            pendingBlocker = blocker;
        }

        void clearPending() { plan(null, null, null); }
    }

    private final Map<Key, State> states = new HashMap<>();
    private final Ports ports;

    QuotaAnchors(Ports ports) { this.ports = ports; }

    static boolean enabled(SessionTarget.Quota quota) { return quota.affinity().isPresent(); }

    /** Keeps the state of quotas that still have affinity; a quota that gains it adopts its members. */
    void retarget(SessionTarget target) {
        var keep = new LinkedHashSet<Key>();
        for (var group : target.groups()) for (var quota : group.quotas()) {
            if (!enabled(quota)) continue;
            var key = new Key(group.id(), quota.id());
            keep.add(key);
            states.computeIfAbsent(key, k -> new State());
        }
        states.keySet().retainAll(keep);
    }

    private long rederivations;

    /** A host replacement intent completed: every quota re-derives its anchor from its members. */
    void readopt() {
        rederivations++;
        for (var state : states.values()) state.adopt = true;
    }

    /** Re-derivations requested by completed replacement intents. */
    long rederivations() { return rederivations; }

    String anchor(Key key) {
        var state = states.get(key);
        return state == null ? null : state.anchor;
    }

    Set<String> anchors() {
        var result = new LinkedHashSet<String>();
        for (var state : states.values()) if (state.anchor != null) result.add(state.anchor);
        return result;
    }

    private static boolean eligible(CapacitySnapshot.Member member, SessionTarget.Quota quota) {
        return quota.candidates().contains(member.candidate()) && SessionController.includes(member.expected(), quota.directions())
                && member.complete() && !member.draining() && member.heldAttachments() == 0;
    }

    private static boolean confirmed(CapacitySnapshot.Member member) { return member.covered() == member.expected(); }

    private static boolean settled(CapacitySnapshot.Member member) { return member.stable() == member.expected(); }

    /** The commit points: adoption, removal, a pending failover or return, and the first member. */
    List<Change> observe(SessionTarget target, List<CapacitySnapshot.Member> members) {
        var changes = new ArrayList<Change>();
        for (var group : target.groups()) for (var quota : group.quotas()) {
            var key = new Key(group.id(), quota.id());
            var state = states.get(key);
            if (state == null) continue;
            var candidates = members.stream().filter(member -> eligible(member, quota)).toList();
            if (state.adopt) {
                state.adopt = false;
                String derived = derive(candidates.stream().filter(QuotaAnchors::settled).toList());
                if (derived != null) {
                    if (!derived.equals(state.anchor)) changes.add(new Change(key, state.anchor, derived, AffinityCause.ADOPTED, null));
                    state.anchor = derived;
                    state.clearPending();
                    continue;
                }
            }
            if (state.anchor != null && !quota.candidates().contains(state.anchor)) {
                changes.add(new Change(key, state.anchor, null, AffinityCause.REMOVED, null));
                state.anchor = null;
                state.clearPending();
            }
            var confirmed = candidates.stream().filter(QuotaAnchors::confirmed).toList();
            if (state.pending != null && confirmed.stream().anyMatch(member -> member.candidate().equals(state.pending))) {
                if (!state.pending.equals(state.anchor)) {
                    changes.add(new Change(key, state.anchor, state.pending, state.pendingCause, state.pendingBlocker));
                    state.anchor = state.pending;
                }
                state.clearPending();
            } else if (state.anchor == null && !confirmed.isEmpty()) {
                var first = confirmed.stream().min(Comparator.comparingLong(CapacitySnapshot.Member::joinedAt)
                        .thenComparingInt(member -> ports.registration(member.candidate()))).orElseThrow();
                changes.add(new Change(key, null, first.candidate(), AffinityCause.INITIAL, null));
                state.anchor = first.candidate();
                state.clearPending();
            }
        }
        return changes;
    }

    /** The candidate with the most members; ties go to the earliest confirmed member, then registration order. */
    private String derive(List<CapacitySnapshot.Member> members) {
        var count = new HashMap<String, Integer>();
        var earliest = new HashMap<String, Long>();
        for (var member : members) {
            count.merge(member.candidate(), 1, Integer::sum);
            earliest.merge(member.candidate(), member.joinedAt(), Math::min);
        }
        return count.keySet().stream().min(Comparator.<String>comparingInt(count::get).reversed()
                .thenComparingLong(earliest::get).thenComparingInt(ports::registration)).orElse(null);
    }

    /** A confirmed recovery member: a failover when the quota's anchor is unavailable and it is another candidate. */
    void recovered(SessionTarget target, SessionController.Candidate candidate) {
        for (var group : target.groups()) for (var quota : group.quotas()) {
            var state = states.get(new Key(group.id(), quota.id()));
            if (state == null || state.anchor == null || state.anchor.equals(candidate.id())
                    || !quota.candidates().contains(candidate.id())) continue;
            var blocker = ports.unavailable(ports.candidate(state.anchor), quota);
            if (blocker != null) state.plan(candidate.id(), AffinityCause.FAILOVER, blocker);
        }
    }

    /**
     * The one candidate every start for the quota's deficit uses: the anchor when available, otherwise the first
     * available candidate in ranking order. Waits never move the quota to another candidate.
     */
    Growth growth(Key key, SessionTarget.Quota quota, Map<String, Long> avoid, List<SessionController.BlockedStart> suppressed) {
        var state = states.get(key);
        long now = ports.now();
        CarrierCache.Suppression blocker = null;
        boolean anchorAvoided = state.anchor != null && now < avoid.getOrDefault(state.anchor, Long.MIN_VALUE);
        if (state.anchor != null) {
            var anchor = ports.candidate(state.anchor);
            blocker = anchor == null ? CarrierCache.Suppression.STALE : ports.unavailable(anchor, quota);
            if (blocker == null && !anchorAvoided) {
                state.clearPending();
                return start(anchor, now, suppressed);
            }
        }
        Long retry = null;
        boolean avoided = false;
        for (var candidate : ports.ranked(quota.candidates())) {
            long until = avoid.getOrDefault(candidate.id(), Long.MIN_VALUE);
            if (now < until) {
                Long wake = until == Time.NEVER ? null : until;
                suppressed.add(new SessionController.BlockedStart(candidate, CarrierCache.Suppression.CANDIDATE_AVOIDED, wake));
                retry = earliest(retry, wake);
                avoided = true;
                continue;
            }
            var reason = candidate.id().equals(state.anchor) ? blocker : ports.unavailable(candidate, quota);
            if (reason != null) {
                long delay = ports.retryDelay(candidate);
                Long next = delay > 0 ? Time.add(now, delay) : null;
                suppressed.add(new SessionController.BlockedStart(candidate, reason, next));
                retry = earliest(retry, next);
                continue;
            }
            var growth = start(candidate, now, suppressed);
            if (growth.candidate() != null) {
                if (state.anchor != null && !anchorAvoided) state.plan(candidate.id(), AffinityCause.FAILOVER, blocker);
                else state.clearPending();
            }
            return new Growth(growth.candidate(), earliest(retry, growth.retry()), growth.hostWait(), avoided);
        }
        return new Growth(null, retry, false, avoided);
    }

    private Growth start(SessionController.Candidate candidate, long now, List<SessionController.BlockedStart> suppressed) {
        Long after = ports.dialAfter(candidate, now);
        if (after == null) return new Growth(candidate, null, false, false);
        suppressed.add(new SessionController.BlockedStart(candidate, CarrierCache.Suppression.DIAL_AFTER, after));
        return new Growth(null, after, true, false);
    }

    private record Return(SessionController.Candidate candidate, long eligibleAt) {}

    /**
     * The return target ranked before the anchor: available, past its hold and, at the same tier and standby
     * status, through the upgrade gate. Without an eligible one, the first candidate to become eligible.
     */
    private Return returnTarget(SessionTarget.Quota quota, SessionController.Candidate anchor, long now) {
        var hold = quota.affinity().orElseThrow().returnHold();
        if (hold.isEmpty()) return null;
        long holdNanos = Time.nanos(hold.get());
        Return next = null;
        for (var candidate : ports.ranked(quota.candidates())) {
            if (candidate.id().equals(anchor.id())) break;
            var blocker = ports.unavailable(candidate, quota);
            // A cooling candidate becomes eligible at the end of its hold, which follows its retry time.
            if (blocker != null && blocker != CarrierCache.Suppression.COOLING && blocker != CarrierCache.Suppression.RETRY_AFTER) continue;
            if (candidate.standby() == anchor.standby() && candidate.tier() == anchor.tier()
                    && !ports.upgradeGate(candidate, anchor, now)) continue;
            Long since = ports.returnSince(candidate);
            long at = since == null ? Long.MIN_VALUE : since == Time.NEVER ? Time.NEVER : Time.add(since, holdNanos);
            if (blocker != null && now >= at) continue;
            if (now >= at) return new Return(candidate, at);
            if (next == null || at < next.eligibleAt()) next = new Return(candidate, at);
        }
        return next;
    }

    /**
     * A return to a better candidate, otherwise the replacement of one member not on the anchor. Both start only
     * after the anchor has a settled member and pause while the anchor is unavailable.
     */
    Maintenance maintain(Key key, SessionTarget.Quota quota, List<CapacitySnapshot.Member> members,
                         List<SessionController.BlockedStart> suppressed) {
        var state = states.get(key);
        if (state.anchor == null) return null;
        var anchor = ports.candidate(state.anchor);
        if (anchor == null || ports.unavailable(anchor, quota) != null) return null;
        var live = members.stream().filter(member -> !member.draining())
                .sorted(Comparator.comparingLong(CapacitySnapshot.Member::joinedAt)).toList();
        if (live.stream().noneMatch(member -> member.candidate().equals(anchor.id()) && settled(member))) return null;
        long now = ports.now();
        Long retry = null;
        var target = returnTarget(quota, anchor, now);
        if (target != null && now >= target.eligibleAt()) {
            var drain = live.stream().filter(member -> member.candidate().equals(anchor.id())).findFirst().orElseThrow();
            Long after = ports.dialAfter(target.candidate(), now);
            if (after == null) {
                state.plan(target.candidate().id(), AffinityCause.RETURN, null);
                return new Maintenance(target.candidate(), drain.id(), null, false);
            }
            suppressed.add(new SessionController.BlockedStart(target.candidate(), CarrierCache.Suppression.DIAL_AFTER, after));
            return new Maintenance(null, null, after, true);
        }
        if (target != null && target.eligibleAt() != Time.NEVER) retry = target.eligibleAt();
        var mixed = live.stream().filter(member -> !member.candidate().equals(anchor.id())).findFirst();
        if (mixed.isPresent()) {
            Long after = ports.dialAfter(anchor, now);
            if (after == null) return new Maintenance(anchor, mixed.get().id(), retry, false);
            suppressed.add(new SessionController.BlockedStart(anchor, CarrierCache.Suppression.DIAL_AFTER, after));
            return new Maintenance(null, null, earliest(retry, after), true);
        }
        return retry == null ? null : new Maintenance(null, null, retry, false);
    }

    /** The snapshot view of every quota with affinity. */
    List<SessionControl.AnchorView> views(SessionTarget target) {
        var result = new ArrayList<SessionControl.AnchorView>();
        long now = ports.now();
        for (var group : target.groups()) for (var quota : group.quotas()) {
            var state = states.get(new Key(group.id(), quota.id()));
            if (state == null) continue;
            var anchor = state.anchor == null ? null : ports.candidate(state.anchor);
            var target0 = anchor == null ? null : returnTarget(quota, anchor, now);
            result.add(new SessionControl.AnchorView(group.id(), quota.id(), Optional.ofNullable(state.anchor),
                    Optional.ofNullable(target0).map(r -> r.candidate().id()),
                    Optional.ofNullable(target0).filter(r -> r.eligibleAt() != Long.MIN_VALUE && r.eligibleAt() != Time.NEVER)
                            .map(Return::eligibleAt)));
        }
        return List.copyOf(result);
    }

    private static Long earliest(Long first, Long second) {
        return first == null || (second != null && second < first) ? second : first;
    }
}
