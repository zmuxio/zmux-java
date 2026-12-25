package io.zmux.control;

import io.zmux.MemberId;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.BiPredicate;
import java.util.function.Predicate;

/**
 * The primary ratio of a member quota: of the quota's counted members, which carry traffic as primaries and which
 * stand by. The evaluation is a pure function of the ranked candidates, the upgrade gate, the degraded candidates,
 * the members and their previous roles; it starts from the previous roles and changes as few as it can.
 */
final class PrimaryRoles {
    private PrimaryRoles() {}

    /**
     * What the evaluation reads of the controller: the quota's candidates in controller order (registered standby
     * status, tier, score under score ranking, registration), whether that order ranks by score, the automatic
     * upgrade gate, a pending ordinary or peer retry, and the candidates degraded in the quota's directions.
     */
    record Ranking(List<Candidate> order, boolean scoreRanked,
                   BiPredicate<Candidate, Candidate> gate,
                   Predicate<Candidate> retryPending, Predicate<String> degraded) {}

    /** A member matched to the quota: complete and stable in every expected direction or not, held, and its last role. */
    record Member(MemberId id, String candidate, boolean settled, boolean held, boolean primary) {}

    private record Ranked(Member member, Candidate candidate, int rank) {}

    /** The primaries among {@code n} counted members: at least one while any member is counted. */
    static int primaryCount(int n, int percent) {
        return n == 0 ? 0 : Math.max(1, n * percent / 100);
    }

    /**
     * The primary members. Zero percent keeps every member primary. A held member keeps its role and is not counted.
     * A standby that would replace a primary once it settles is added to {@code unsettled}.
     */
    static Set<MemberId> primaries(int percent, Ranking ranking, List<Member> members, Set<MemberId> unsettled) {
        var out = new HashSet<MemberId>();
        var rank = new HashMap<String, Integer>();
        var byId = new HashMap<String, Candidate>();
        for (int i = 0; i < ranking.order().size(); i++) {
            var c = ranking.order().get(i);
            rank.put(c.id(), i);
            byId.put(c.id(), c);
        }
        var counted = new ArrayList<Ranked>();
        for (var m : members) {
            if (percent == 0 || (m.held() && m.primary())) out.add(m.id());
            if (percent == 0 || m.held()) continue;
            counted.add(new Ranked(m, byId.get(m.candidate()), rank.getOrDefault(m.candidate(), ranking.order().size())));
        }
        counted.sort(Comparator.comparingInt(Ranked::rank).thenComparingLong(r -> r.member().id().value()));
        boolean[] primary = choose(percent, counted, ranking, unsettled);
        for (int i = 0; i < counted.size(); i++) if (primary[i]) out.add(counted.get(i).member().id());
        return out;
    }

    /**
     * Keeps the previous primaries, demotes the worst-ranked while there are too many, promotes the best-ranked
     * standbys while there are too few, then swaps a qualifying standby in for the worst-ranked primary while one's
     * candidate ranks strictly before it. Each swap improves the rank of the primary set, so the loop ends; members
     * of one candidate share a rank and never swap.
     */
    private static boolean[] choose(int percent, List<Ranked> members, Ranking ranking, Set<MemberId> unsettled) {
        int k = primaryCount(members.size(), percent);
        var primary = new boolean[members.size()];
        int count = 0;
        for (int i = 0; i < members.size(); i++) {
            if (members.get(i).member().primary()) {
                primary[i] = true;
                count++;
            }
        }
        for (int i = members.size() - 1; i >= 0 && count > k; i--) {
            if (primary[i]) {
                primary[i] = false;
                count--;
            }
        }
        for (int i = 0; i < members.size() && count < k; i++) {
            if (!primary[i]) {
                primary[i] = true;
                count++;
            }
        }
        while (true) {
            int worst = -1;
            for (int i = members.size() - 1; i >= 0 && worst < 0; i--) if (primary[i]) worst = i;
            boolean swapped = false;
            for (int i = 0; worst >= 0 && i < members.size() && members.get(i).rank() < members.get(worst).rank(); i++) {
                if (primary[i] || !qualifies(members.get(i), members.get(worst), ranking)) continue;
                if (!members.get(i).member().settled()) {
                    unsettled.add(members.get(i).member().id());
                } else {
                    primary[i] = true;
                    primary[worst] = false;
                    swapped = true;
                    break;
                }
            }
            if (!swapped) return primary;
        }
    }

    /**
     * Whether standby {@code x} may replace primary {@code y} once settled: not degraded, and either a better standby
     * status or tier, static choice (registration order is a standing preference), or, under score ranking at the
     * same standby status and tier, through the automatic upgrade gate. A pending retry holds it back under every
     * choice; the shared gate does not read it.
     */
    private static boolean qualifies(Ranked x, Ranked y, Ranking ranking) {
        var a = x.candidate();
        if (ranking.degraded().test(x.member().candidate()) || ranking.retryPending().test(a)) return false;
        var b = y.candidate();
        // x ranks before y, so x's candidate is in the order; y's unranked candidate yields to any ranked one.
        if (b == null || a.standby() != b.standby() || a.tier() != b.tier() || !ranking.scoreRanked()) return true;
        return ranking.gate().test(a, b);
    }
}
