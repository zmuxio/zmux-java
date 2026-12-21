package io.zmux.internal.core;

/**
 * How many stream directions hold unsent data back for the peer's stream credit, or the stream limit, on one pipe or on
 * every pipe of the session. A direction counts in at most one of them ({@link StreamSend.SendPart#holdCredit}).
 */
final class CreditHold {
    private int count;

    int count() { return count; }
    void add(int delta) { count += delta; }
}
