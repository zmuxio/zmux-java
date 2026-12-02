package io.zmux.carrier;

import java.util.Objects;
import java.util.Set;

/**
 * The authoritative observer of a {@link PhysicalLeg}, bound to the boundary and traffic it measures.
 *
 * @param observer the stable ID of the observer; only its counters enter the leg
 * @param boundary the billed boundary the counters are taken at
 * @param scope the covered traffic scope, such as the whole line direction when the provider exposes no more
 * @param classes the traffic classes the counter covers; empty when it covers all traffic in the scope
 */
public record PhysicalProvider(String observer, String boundary, String scope, Set<String> classes) {
    public PhysicalProvider {
        if (Objects.requireNonNull(observer, "observer").isEmpty() || Objects.requireNonNull(boundary, "boundary").isEmpty()
                || Objects.requireNonNull(scope, "scope").isEmpty())
            throw new IllegalArgumentException("a physical provider states its observer, boundary and scope");
        classes = Set.copyOf(classes);
    }
}
