package io.zmux.shaping;

/**
 * Private sampling state for one ordinary record layout. Each sample returns a distinct plan.
 * The session finishes the cursor once, accepting zero, the first, or all samples.
 * Stateful policies publish only the accepted prefix, including its random draws.
 */
@FunctionalInterface
public interface RecordCursor {
    RecordPlan sample(RecordView view);

    /** Stateless functions of the view have nothing to publish. */
    default void finish(int accepted) {}
}
