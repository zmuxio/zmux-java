package io.zmux.shaping;

/**
 * Returns the {@link Shaper} of an outbound pipe, called when the pipe sends its first record under the
 * current factory; null: the pipe is not shaped. May be called by several sessions at once.
 */
@FunctionalInterface
public interface ShaperFactory {
    /** Static rate constraints to validate before installation. */
    default GateRequirement gateRequirement() { return GateRequirement.NONE; }

    /** Join handshake plans installed with this selection. */
    default io.zmux.carrier.HandshakeShaper handshakeShaper() { return null; }

    /**
     * The budget of the direction an end of {@code role} sends, for a session configured without
     * {@link io.zmux.ZmuxConfig.Builder#shapingBudget}; null (the default) keeps Lightweight with no
     * cover account. {@link io.zmux.Role#AUTO} must give null.
     */
    default java.util.function.Supplier<ShapingBudget> budget(io.zmux.Role role) { return null; }

    /**
     * Called once per installation, before any instance is created, with the names of the budget the factory is
     * installed under. An exception, such as for a charge or an account the budget does not define, fails the
     * installation whether or not any pipe exists.
     */
    default void install(ShapingNames names) {}

    Shaper create(ShapedPipe pipe);
}
