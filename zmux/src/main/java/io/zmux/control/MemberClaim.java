package io.zmux.control;

import io.zmux.PipeId;

import java.util.List;
import java.util.Objects;

/**
 * The pipes that together form one member of a registered candidate, for pipes the controller did not open: pipe 0
 * and those the host added itself. The order of {@code pipes} has no meaning.
 *
 * <p>With {@code keep} the member fills a quota, but the controller never drains it by itself: not as a surplus, for a
 * rotation, a better candidate or carrier affinity, nor when the target no longer wants it. Only the host retires it,
 * with a capacity change, a {@link SessionTarget.Replacement} that names it or by closing its pipes.
 *
 * @see ManageOptions.Builder#claim
 * @see SessionControl#claim
 */
public record MemberClaim(String candidate, List<PipeId> pipes, boolean keep) {
    public MemberClaim {
        Objects.requireNonNull(candidate, "candidate");
        pipes = List.copyOf(pipes);
        if (pipes.isEmpty()) throw new IllegalArgumentException("claim names no pipe");
    }

    /** A claim of a member that the controller may drain like one it opened. */
    public MemberClaim(String candidate, List<PipeId> pipes) { this(candidate, pipes, false); }
}
