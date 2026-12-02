package io.zmux.internal.join;

/** The pipe descriptor in a Hello. Direction is 0 up, 1 down or 2 bidirectional.
 * Status is a {@link io.zmux.internal.wire.PipeStatus} value. */
public record JoinPipe(long id, int direction, long fateGroup, long priority, int status) {}
