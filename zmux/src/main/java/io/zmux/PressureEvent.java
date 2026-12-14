package io.zmux;

/** A pressure transition at one budget cut. Gaps in sequence indicate coalescing. */
public record PressureEvent(long sequence, boolean pressure, long used, long limit) {}
