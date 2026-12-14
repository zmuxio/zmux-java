package io.zmux.shaping;

/**
 * A charge of the installed budget, resolved from its name by {@link ShapingNames#charge}. A plan or a cover request
 * that carries it pays its increment under that charge instead of the default of its unit class.
 */
public interface Charge {
    /** The name the budget gives the charge. */
    String name();
}
