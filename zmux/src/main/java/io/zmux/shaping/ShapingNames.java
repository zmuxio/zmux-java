package io.zmux.shaping;

/** Resolves the names of the budget a shaper is installed under. The handles stay valid while the names are defined. */
public interface ShapingNames {
    /** The charge of this name; {@link IllegalArgumentException} when the budget defines none, which fails the installation. */
    Charge charge(String name);

    /** The account of this name; {@link IllegalArgumentException} when the budget defines none, which fails the installation. */
    AccountRef account(String name);

    /** The definition of the account of this name; null when the budget defines none. */
    Account definition(String name);
}
