package io.zmux;

/** Receives the terminal result of each authorized inbound Join, asynchronously and off the session loop. */
@FunctionalInterface
public interface InboundJoinHook {
    void inboundJoin(InboundJoin result);
}
