package io.zmux.carrier;

import io.zmux.Direction;
import java.util.Objects;

/**
 * One billed physical leg in one direction: the identity under which physical fee observations are summed. Pipes,
 * lanes and requests that reuse the leg share it, so they never multiply its total.
 *
 * @param line the stable ID of the billed line
 * @param leg the stable ID of the physical leg on that line
 * @param direction the local direction at the observation boundary: {@link Direction#OUTBOUND} for what this
 *     endpoint sends
 */
public record PhysicalLeg(String line, String leg, Direction direction) {
    public PhysicalLeg {
        if (Objects.requireNonNull(line, "line").isEmpty() || Objects.requireNonNull(leg, "leg").isEmpty())
            throw new IllegalArgumentException("a physical leg needs a line and a leg ID");
        Objects.requireNonNull(direction, "direction");
    }
}
