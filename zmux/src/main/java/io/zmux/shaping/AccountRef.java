package io.zmux.shaping;

/**
 * An account of the installed budget, resolved from its name by {@link ShapingNames#account}: the target of
 * {@link Effects#release} and {@link Effects#credit} and the subject of {@link ShapingMeters#left}.
 */
public interface AccountRef {
    /** The name the budget gives the account. */
    String name();
}
