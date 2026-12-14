package io.zmux.shaping;

import java.util.Set;

/**
 * Shaper customizes record sizes and timing. The session calls its methods one at a time on
 * its own thread; they must not block or call methods of the session. A runtime exception stops the shaping of the pipe.
 */
public interface Shaper {
    /** Static rate constraints to validate before installation. */
    default GateRequirement gateRequirement() { return GateRequirement.NONE; }

    /**
     * Called once, before {@link #capabilities}, with the names of the budget the instance is installed under. An
     * exception fails the installation.
     */
    default void install(ShapingNames names) {}

    /** Called once, when the instance is installed. */
    Set<Capability> capabilities();

    /** Opens a private cursor for outgoing records with {@link Capability#PLAN}. */
    default RecordCursor beginRecords() { return send -> new RecordPlan(); }

    /** Called for a selected native datagram when requested by the instance. */
    default void planDatagram(DatagramView view, UnitPlan plan, Effects effects) {}

    /** Receives a notification; effects is cleared. Unknown kinds should be ignored. */
    void onEvent(Event event, Effects effects);
}
